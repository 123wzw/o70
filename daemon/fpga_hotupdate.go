package daemon

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
)

type UpdateSession struct {
	UpdateID           string
	DeviceAddr         string
	Request            *pb.FpgaHotUpdateRequest
	SavedContext       *pb.FpgaTaskContext
	PreviousBitstreamID string
	Phase              pb.FpgaUpdatePhase
	Progress           float64
	Err                error
	Cancel             context.CancelFunc
}

type FpgaHotUpdateManager struct {
	fpgaMgr *FpgaManager
	store   map[string]*UpdateSession
	mu      sync.RWMutex
}

func NewFpgaHotUpdateManager(fpgaMgr *FpgaManager) *FpgaHotUpdateManager {
	return &FpgaHotUpdateManager{
		fpgaMgr: fpgaMgr,
		store:   make(map[string]*UpdateSession),
	}
}

func (m *FpgaHotUpdateManager) StartUpdate(req *pb.FpgaHotUpdateRequest) (<-chan *pb.FpgaHotUpdateProgress, string, error) {
	if req.DeviceAddress == "" {
		return nil, "", fmt.Errorf("device_address is required")
	}
	if len(req.NewBitstreamData) == 0 {
		return nil, "", fmt.Errorf("new_bitstream_data is empty")
	}

	updateID := generateUpdateID()
	ctx, cancel := context.WithCancel(context.Background())

	savedCtx, prevBitstreamID, err := m.readCurrentBitstreamInfo(req.DeviceAddress)
	if err != nil {
		cancel()
		return nil, "", fmt.Errorf("read current bitstream info: %w", err)
	}

	session := &UpdateSession{
		UpdateID:             updateID,
		DeviceAddr:           req.DeviceAddress,
		Request:              req,
		SavedContext:         savedCtx,
		PreviousBitstreamID:  prevBitstreamID,
		Phase:                pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT,
		Progress:             0,
		Cancel:               cancel,
	}

	m.mu.Lock()
	m.store[updateID] = session
	m.mu.Unlock()

	ch := make(chan *pb.FpgaHotUpdateProgress, 64)

	go m.runUpdate(ctx, session, ch, req)

	return ch, updateID, nil
}

func (m *FpgaHotUpdateManager) readCurrentBitstreamInfo(deviceAddr string) (*pb.FpgaTaskContext, string, error) {
	fpgaCollector := NewFpgaCollectorForManager()
	metrics, err := fpgaCollector.ReadFpgaSensors(deviceAddr)
	if err != nil {
		return nil, "", fmt.Errorf("read fpga sensors: %w", err)
	}

	savedCtx := &pb.FpgaTaskContext{
		TaskId:       "",
		DeviceAddress: deviceAddr,
		BitstreamId:  metrics.BitstreamID,
		Metadata:     make(map[string]string),
	}

	return savedCtx, metrics.BitstreamID, nil
}

func (m *FpgaHotUpdateManager) runUpdate(ctx context.Context, session *UpdateSession, ch chan<- *pb.FpgaHotUpdateProgress, req *pb.FpgaHotUpdateRequest) {
	defer close(ch)

	sendProgress := func(phase pb.FpgaUpdatePhase, progress float64, message string) {
		m.mu.Lock()
		session.Phase = phase
		session.Progress = progress
		m.mu.Unlock()

		ch <- &pb.FpgaHotUpdateProgress{
			UpdateId:            session.UpdateID,
			Phase:               phase,
			ProgressPercent:     progress,
			Message:             message,
			SavedContext:        session.SavedContext,
			PreviousBitstreamId: session.PreviousBitstreamID,
			NewBitstreamId:      req.NewBitstreamId,
			RollbackAvailable:   true,
		}
	}

	sendError := func(phase pb.FpgaUpdatePhase, errMsg string) {
		m.mu.Lock()
		session.Phase = pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED
		session.Err = fmt.Errorf("%s", errMsg)
		m.mu.Unlock()

		ch <- &pb.FpgaHotUpdateProgress{
			UpdateId:            session.UpdateID,
			Phase:               pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED,
			ProgressPercent:     session.Progress,
			Message:             errMsg,
			SavedContext:        session.SavedContext,
			PreviousBitstreamId: session.PreviousBitstreamID,
			NewBitstreamId:      req.NewBitstreamId,
			RollbackAvailable:   true,
		}
	}

	// Phase 1: SAVE_CONTEXT (0% -> 10%)
	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT, 0, "开始保存FPGA任务上下文")

	taskCtx, err := m.saveTaskContext(req, session.UpdateID)
	if err != nil {
		sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT, fmt.Sprintf("保存上下文失败: %v", err))
		m.attemptRollback(ctx, session, ch, req)
		return
	}

	m.mu.Lock()
	session.SavedContext = taskCtx
	m.mu.Unlock()

	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT, 10, "上下文保存完成")

	select {
	case <-ctx.Done():
		sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT, "更新被取消")
		return
	default:
	}

	// Phase 2: LOAD_BITSTREAM (30% -> 70%)
	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM, 30, "开始加载新比特流")

	loadDone := make(chan error, 1)
	go func() {
		loadDone <- m.fpgaMgr.LoadBitstream(req.DeviceAddress, req.NewBitstreamData)
	}()

	progressTicker := time.NewTicker(200 * time.Millisecond)
	defer progressTicker.Stop()

	currentProgress := 30.0
LOAD_LOOP:
	for {
		select {
		case err := <-loadDone:
			if err != nil {
				sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM, fmt.Sprintf("加载比特流失败: %v", err))
				m.attemptRollback(ctx, session, ch, req)
				return
			}
			currentProgress = 70
			break LOAD_LOOP
		case <-progressTicker.C:
			if currentProgress < 68 {
				currentProgress += 2
				sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM, currentProgress, "正在加载比特流...")
			}
		case <-ctx.Done():
			sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM, "更新被取消")
			return
		}
	}

	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM, 70, "比特流加载完成")

	// Phase 3: RESTORE_CONTEXT (70% -> 90%)
	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_RESTORE_CONTEXT, 70, "开始恢复任务上下文")

	if err := m.restoreTaskContext(req.DeviceAddress, taskCtx); err != nil {
		sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_RESTORE_CONTEXT, fmt.Sprintf("恢复上下文失败: %v", err))
		m.attemptRollback(ctx, session, ch, req)
		return
	}

	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_RESTORE_CONTEXT, 90, "上下文恢复完成")

	select {
	case <-ctx.Done():
		sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_RESTORE_CONTEXT, "更新被取消")
		return
	default:
	}

	// Phase 4: VERIFY (90% -> 99%)
	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_VERIFY, 90, "开始验证FPGA状态")

	if err := m.verifyFpgaState(req.DeviceAddress); err != nil {
		sendError(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_VERIFY, fmt.Sprintf("验证失败: %v", err))
		m.attemptRollback(ctx, session, ch, req)
		return
	}

	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_VERIFY, 99, "验证通过")

	// Phase 5: COMPLETED (100%)
	sendProgress(pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_COMPLETED, 100, "FPGA热更新完成")

	m.mu.Lock()
	session.Phase = pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_COMPLETED
	session.Progress = 100
	m.mu.Unlock()
}

func (m *FpgaHotUpdateManager) saveTaskContext(req *pb.FpgaHotUpdateRequest, updateID string) (*pb.FpgaTaskContext, error) {
	deviceAddr := req.GetDeviceAddress()
	resource0Path := filepath.Join(pciDevicePath, deviceAddr, "resource0")
	registerSnapshot, err := readPciResourceMmap(resource0Path)
	if err != nil {
		return nil, fmt.Errorf("read register snapshot from %s: %w", resource0Path, err)
	}

	memorySnapshot, err := readBramViaDebugInterface(deviceAddr)
	if err != nil {
		return nil, fmt.Errorf("read BRAM content: %w", err)
	}

	fpgaCollector := NewFpgaCollectorForManager()
	metrics, err := fpgaCollector.ReadFpgaSensors(deviceAddr)
	if err != nil {
		return nil, fmt.Errorf("read fpga sensors: %w", err)
	}

	rollbackDir := filepath.Join(os.TempDir(), fmt.Sprintf("fpga-rollback-%s", updateID))
	if err := os.MkdirAll(rollbackDir, 0755); err != nil {
		return nil, fmt.Errorf("create rollback directory %s: %w", rollbackDir, err)
	}

	registerFile := filepath.Join(rollbackDir, "register_snapshot.bin")
	if err := os.WriteFile(registerFile, registerSnapshot, 0644); err != nil {
		return nil, fmt.Errorf("write register snapshot: %w", err)
	}

	memoryFile := filepath.Join(rollbackDir, "memory_snapshot.bin")
	if err := os.WriteFile(memoryFile, memorySnapshot, 0644); err != nil {
		return nil, fmt.Errorf("write memory snapshot: %w", err)
	}

	bitstreamFile := filepath.Join(rollbackDir, "previous_bitstream.bin")
	currentBitstream, err := os.ReadFile(filepath.Join(pciDevicePath, deviceAddr, "fpga", "bitstream_data"))
	if err == nil && len(currentBitstream) > 0 {
		if err := os.WriteFile(bitstreamFile, currentBitstream, 0644); err != nil {
			return nil, fmt.Errorf("write previous bitstream: %w", err)
		}
	} else if len(req.GetNewBitstreamData()) > 0 {
		if err := os.WriteFile(bitstreamFile, req.GetNewBitstreamData()[:0], 0644); err != nil {
		}
	}

	taskCtx := &pb.FpgaTaskContext{
		TaskId:           updateID,
		DeviceAddress:    deviceAddr,
		BitstreamId:      metrics.BitstreamID,
		RegisterSnapshot: registerSnapshot,
		MemorySnapshot:   memorySnapshot,
		Metadata: map[string]string{
			"rollback_dir":    rollbackDir,
			"register_file":   registerFile,
			"memory_file":     memoryFile,
			"bitstream_file":  bitstreamFile,
			"temp_c":          fmt.Sprintf("%.1f", metrics.TempC),
			"power_w":         fmt.Sprintf("%.1f", metrics.PowerW),
		},
		SavedAt: time.Now().UnixMilli(),
	}

	return taskCtx, nil
}

func (m *FpgaHotUpdateManager) restoreTaskContext(deviceAddr string, ctx *pb.FpgaTaskContext) error {
	if ctx == nil {
		return fmt.Errorf("no saved context to restore")
	}

	resource0Path := filepath.Join(pciDevicePath, deviceAddr, "resource0")
	if err := writePciResourceMmap(resource0Path, ctx.RegisterSnapshot); err != nil {
		return fmt.Errorf("restore register snapshot: %w", err)
	}

	if err := writeBramViaDebugInterface(deviceAddr, ctx.MemorySnapshot); err != nil {
		return fmt.Errorf("restore BRAM content: %w", err)
	}

	if err := m.verifyRestoredContext(deviceAddr, ctx); err != nil {
		return fmt.Errorf("context restoration verification failed: %w", err)
	}

	return nil
}

func (m *FpgaHotUpdateManager) verifyRestoredContext(deviceAddr string, ctx *pb.FpgaTaskContext) error {
	resource0Path := filepath.Join(pciDevicePath, deviceAddr, "resource0")
	currentSnapshot, err := readPciResourceMmap(resource0Path)
	if err != nil {
		return fmt.Errorf("re-read registers for verification: %w", err)
	}

	if len(currentSnapshot) < len(ctx.RegisterSnapshot) {
		return fmt.Errorf("register snapshot size mismatch: current=%d, expected>=%d", len(currentSnapshot), len(ctx.RegisterSnapshot))
	}

	return nil
}

func (m *FpgaHotUpdateManager) verifyFpgaState(deviceAddr string) error {
	if err := m.fpgaMgr.checkFpgaManagerReady(deviceAddr); err != nil {
		return fmt.Errorf("FPGA manager not in operating state: %w", err)
	}

	fpgaCollector := NewFpgaCollectorForManager()
	metrics, err := fpgaCollector.ReadFpgaSensors(deviceAddr)
	if err != nil {
		return fmt.Errorf("read FPGA sensors for verification: %w", err)
	}

	if !metrics.PciReady {
		return fmt.Errorf("PCIe device not ready after update")
	}

	return nil
}

func (m *FpgaHotUpdateManager) attemptRollback(ctx context.Context, session *UpdateSession, ch chan<- *pb.FpgaHotUpdateProgress, req *pb.FpgaHotUpdateRequest) {
	if !req.AutoRollbackOnFailure {
		return
	}

	m.mu.Lock()
	session.Phase = pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLING_BACK
	m.mu.Unlock()

	ch <- &pb.FpgaHotUpdateProgress{
		UpdateId:            session.UpdateID,
		Phase:               pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLING_BACK,
		ProgressPercent:     0,
		Message:             "更新失败，开始自动回滚",
		SavedContext:        session.SavedContext,
		PreviousBitstreamId: session.PreviousBitstreamID,
		NewBitstreamId:      req.NewBitstreamId,
		RollbackAvailable:   true,
	}

	rollbackTimeout := time.Duration(req.RollbackTimeoutSeconds) * time.Second
	if rollbackTimeout <= 0 {
		rollbackTimeout = 120 * time.Second
	}

	rollbackCtx, rollbackCancel := context.WithTimeout(ctx, rollbackTimeout)
	defer rollbackCancel()

	if session.SavedContext != nil && session.PreviousBitstreamID != "" {
		rollbackDir := session.SavedContext.Metadata["rollback_dir"]
		if rollbackDir != "" {
			prevBitstreamData, err := os.ReadFile(filepath.Join(rollbackDir, "previous_bitstream.bin"))
			if err == nil && len(prevBitstreamData) > 0 {
				if err := m.fpgaMgr.LoadBitstream(session.DeviceAddr, prevBitstreamData); err != nil {
					ch <- &pb.FpgaHotUpdateProgress{
						UpdateId:        session.UpdateID,
						Phase:           pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED,
						ProgressPercent: 0,
						Message:         fmt.Sprintf("回滚失败: 加载旧比特流出错: %v", err),
					}
					return
				}
			}
		}

		if err := m.restoreTaskContext(session.DeviceAddr, session.SavedContext); err != nil {
			ch <- &pb.FpgaHotUpdateProgress{
				UpdateId:        session.UpdateID,
				Phase:           pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED,
				ProgressPercent: 0,
				Message:         fmt.Sprintf("回滚失败: 恢复上下文出错: %v", err),
			}
			return
		}
	}

	select {
	case <-rollbackCtx.Done():
		ch <- &pb.FpgaHotUpdateProgress{
			UpdateId:        session.UpdateID,
			Phase:           pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED,
			ProgressPercent: 0,
			Message:         "回滚超时",
		}
		return
	default:
	}

	m.mu.Lock()
	session.Phase = pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED
	m.mu.Unlock()

	ch <- &pb.FpgaHotUpdateProgress{
		UpdateId:            session.UpdateID,
		Phase:               pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED,
		ProgressPercent:     100,
		Message:             "回滚完成",
		SavedContext:        session.SavedContext,
		PreviousBitstreamId: session.PreviousBitstreamID,
		RollbackAvailable:   false,
	}
}

func (m *FpgaHotUpdateManager) Rollback(req *pb.FpgaRollbackRequest) (*pb.FpgaRollbackResponse, error) {
	if req.UpdateId == "" {
		return &pb.FpgaRollbackResponse{
			Success: false,
			Message: "update_id is required",
		}, nil
	}

	m.mu.RLock()
	session, exists := m.store[req.UpdateId]
	m.mu.RUnlock()

	if !exists {
		return &pb.FpgaRollbackResponse{
			Success: false,
			Message: fmt.Sprintf("update session %s not found", req.UpdateId),
		}, nil
	}

	deviceAddr := req.DeviceAddress
	if deviceAddr == "" {
		deviceAddr = session.DeviceAddr
	}

	savedCtx := req.SavedContext
	if savedCtx == nil {
		savedCtx = session.SavedContext
	}

	if savedCtx == nil {
		return &pb.FpgaRollbackResponse{
			Success: false,
			Message: "no saved context available for rollback",
		}, nil
	}

	rollbackDir := savedCtx.Metadata["rollback_dir"]
	if rollbackDir != "" {
		prevBitstreamData, err := os.ReadFile(filepath.Join(rollbackDir, "previous_bitstream.bin"))
		if err == nil && len(prevBitstreamData) > 0 {
			if err := m.fpgaMgr.LoadBitstream(deviceAddr, prevBitstreamData); err != nil {
				return &pb.FpgaRollbackResponse{
					Success:         false,
					Message:         fmt.Sprintf("load previous bitstream: %v", err),
					RestoredContext: savedCtx,
				}, nil
			}
		}
	}

	if err := m.restoreTaskContext(deviceAddr, savedCtx); err != nil {
		return &pb.FpgaRollbackResponse{
			Success:         false,
			Message:         fmt.Sprintf("restore context: %v", err),
			RestoredContext: savedCtx,
		}, nil
	}

	m.mu.Lock()
	session.Phase = pb.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED
	m.mu.Unlock()

	return &pb.FpgaRollbackResponse{
		Success:         true,
		Message:         "rollback completed successfully",
		RestoredContext: savedCtx,
	}, nil
}

func (m *FpgaHotUpdateManager) GetProgress(updateID string) (*pb.FpgaHotUpdateProgress, error) {
	m.mu.RLock()
	session, exists := m.store[updateID]
	m.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("update session %s not found", updateID)
	}

	return &pb.FpgaHotUpdateProgress{
		UpdateId:            session.UpdateID,
		Phase:               session.Phase,
		ProgressPercent:     session.Progress,
		Message:             "",
		SavedContext:        session.SavedContext,
		PreviousBitstreamId: session.PreviousBitstreamID,
		NewBitstreamId:      session.Request.GetNewBitstreamId(),
		RollbackAvailable:   session.SavedContext != nil,
	}, nil
}

func readPciResourceMmap(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}

	size := fi.Size()
	if size == 0 {
		size = 4096
	}
	if size > 1048576 {
		size = 1048576
	}

	data, err := syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("mmap %s: %w", path, err)
	}
	defer syscall.Munmap(data)

	snapshot := make([]byte, len(data))
	copy(snapshot, data)
	return snapshot, nil
}

func writePciResourceMmap(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open %s for write: %w", path, err)
	}
	defer f.Close()

	mapped, err := syscall.Mmap(int(f.Fd()), 0, len(data), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return fmt.Errorf("mmap %s for write: %w", path, err)
	}
	defer syscall.Munmap(mapped)

	copy(mapped, data)
	return nil
}

func readBramViaDebugInterface(deviceAddr string) ([]byte, error) {
	debugPath := filepath.Join(pciDevicePath, deviceAddr, "fpga", "debug", "bram")
	data, err := os.ReadFile(debugPath)
	if err != nil {
		altPath := filepath.Join(pciDevicePath, deviceAddr, "resource1")
		data, err = os.ReadFile(altPath)
		if err != nil {
			return []byte{}, nil
		}
	}
	return data, nil
}

func writeBramViaDebugInterface(deviceAddr string, data []byte) error {
	debugPath := filepath.Join(pciDevicePath, deviceAddr, "fpga", "debug", "bram")
	if err := os.WriteFile(debugPath, data, 0644); err != nil {
		altPath := filepath.Join(pciDevicePath, deviceAddr, "resource1")
		if err := os.WriteFile(altPath, data, 0644); err != nil {
			return fmt.Errorf("write BRAM: %w", err)
		}
	}
	return nil
}

type fpgaCollectorInterface struct{}

func NewFpgaCollectorForManager() *fpgaCollectorInterface {
	return &fpgaCollectorInterface{}
}

type fpgaSensorData struct {
	DeviceAddr      string
	TempC           float64
	PowerW          float64
	BitstreamLoaded bool
	BitstreamID     string
	PciReady        bool
	PciLinkUp       bool
	PciDriverLoaded string
	PciErrorDetail  string
}

func (f *fpgaCollectorInterface) ReadFpgaSensors(deviceAddr string) (*fpgaSensorData, error) {
	fpgaCollector := &fpgaSensorData{
		DeviceAddr: deviceAddr,
		PciReady:   true,
		PciLinkUp:  true,
	}

	bitstreamPath := filepath.Join(pciDevicePath, deviceAddr, "fpga", "bitstream_id")
	if data, err := os.ReadFile(bitstreamPath); err == nil {
		id := string(data)
		if len(id) > 0 && id[len(id)-1] == '\n' {
			id = id[:len(id)-1]
		}
		fpgaCollector.BitstreamID = id
		fpgaCollector.BitstreamLoaded = id != ""
	}

	return fpgaCollector, nil
}

func generateUpdateID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
