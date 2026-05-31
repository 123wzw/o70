package integration

import (
	"fmt"
	"os/exec"
	"strings"

	pb "github.com/heterocluster/hc-manager/proto"
)

type SlurmJob struct {
	JobID       string
	Name        string
	User        string
	Partition   string
	State       string
	Nodes       string
	Command     string
	Environment map[string]string
	Priority    uint32
}

func ParseSlurmJob(scontrolOutput string) (*SlurmJob, error) {
	job := &SlurmJob{Environment: make(map[string]string)}
	lines := strings.Split(scontrolOutput, "\n")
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
		case "JobId":
			job.JobID = val
		case "JobName":
			job.Name = val
		case "UserId":
			job.User = parseSlurmUser(val)
		case "Partition":
			job.Partition = val
		case "JobState":
			job.State = val
		case "NodeList":
			job.Nodes = val
		case "Command":
			job.Command = val
		case "Priority":
			fmt.Sscanf(val, "%d", &job.Priority)
		}
	}
	if job.JobID == "" {
		return nil, fmt.Errorf("missing JobId in scontrol output")
	}
	return job, nil
}

func ConvertToJobSpec(job *SlurmJob) *pb.JobSpec {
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

func SubmitToSlurm(spec *pb.JobSpec) (string, error) {
	args := []string{"sbatch", "--job-name=" + spec.Name}
	if spec.User != "" {
		args = append(args, "--uid="+spec.User)
	}
	args = append(args, spec.Command)

	cmd := exec.Command(args[0], args[1:]...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("sbatch failed: %s: %w", string(out), err)
	}

	jobID := parseSlurmBatchOutput(string(out))
	if jobID == "" {
		return "", fmt.Errorf("could not parse job id from sbatch output: %s", string(out))
	}
	return jobID, nil
}

func parseSlurmUser(userIdField string) string {
	parts := strings.Split(userIdField, "(")
	if len(parts) > 0 {
		return strings.TrimSpace(parts[0])
	}
	return userIdField
}

func parseSlurmBatchOutput(output string) string {
	output = strings.TrimSpace(output)
	if !strings.HasPrefix(output, "Submitted batch job") {
		return ""
	}
	parts := strings.Fields(output)
	if len(parts) >= 4 {
		return parts[3]
	}
	return ""
}
