package integration

import (
	"fmt"
	"os/exec"
	"strings"

	pb "github.com/heterocluster/hc-manager/proto"
)

type PBSJob struct {
	JobID       string
	Name        string
	User        string
	Queue       string
	State       string
	Nodes       string
	Command     string
	Environment map[string]string
	Priority    uint32
}

func ParsePBSJob(qstatOutput string) (*PBSJob, error) {
	job := &PBSJob{Environment: make(map[string]string)}
	lines := strings.Split(qstatOutput, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		switch key {
		case "Job_Id":
			job.JobID = val
		case "Job_Name":
			job.Name = val
		case "Job_Owner":
			job.User = parsePBSOwner(val)
		case "queue":
			job.Queue = val
		case "job_state":
			job.State = val
		case "exec_vnode":
			job.Nodes = val
		case "Command":
			job.Command = val
		case "Priority":
			fmt.Sscanf(val, "%d", &job.Priority)
		}
	}
	if job.JobID == "" {
		return nil, fmt.Errorf("missing Job_Id in qstat output")
	}
	return job, nil
}

func ConvertToJobSpec(job *PBSJob) *pb.JobSpec {
	spec := &pb.JobSpec{
		JobId:       job.JobID,
		Name:        job.Name,
		User:        job.User,
		Command:     job.Command,
		Env:         job.Environment,
		Priority:    job.Priority,
	}
	return spec
}

func SubmitToPBS(spec *pb.JobSpec) (string, error) {
	args := []string{"qsub", "-N", spec.Name}
	if spec.User != "" {
		args = append(args, "-u", spec.User)
	}
	args = append(args, spec.Command)

	cmd := exec.Command(args[0], args[1:]...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("qsub failed: %s: %w", string(out), err)
	}

	jobID := strings.TrimSpace(string(out))
	if jobID == "" {
		return "", fmt.Errorf("empty job id from qsub output")
	}
	return jobID, nil
}

func parsePBSOwner(ownerField string) string {
	atIdx := strings.Index(ownerField, "@")
	if atIdx > 0 {
		return ownerField[:atIdx]
	}
	return ownerField
}
