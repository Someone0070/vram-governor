package wsproto

import (
	"encoding/json"
	"fmt"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
)

const MsgInstances = "instances"

type InstancesPayload struct {
	NodeID       string                       `json:"node_id"`
	Instances    []domain.InstanceReport      `json:"instances"`
	Observations []capability.LoadObservation `json:"observations,omitempty"`
}

func InstanceSpecArg(args map[string]any) (domain.InstanceSpec, error) {
	var s domain.InstanceSpec
	b, err := json.Marshal(args["spec"])
	if err != nil {
		return s, err
	}
	if err = json.Unmarshal(b, &s); err != nil {
		return s, err
	}
	return s, s.Validate(false)
}
func ValidateInstanceCommand(command string, args map[string]any) error {
	switch command {
	case "resolve_instance":
		_, err := InstanceSpecArg(args)
		return err
	case "start_instance":
		s, err := InstanceSpecArg(args)
		if err != nil {
			return err
		}
		if err = s.Validate(true); err != nil {
			return err
		}
		b, _ := json.Marshal(args["generation"])
		var g uint64
		if json.Unmarshal(b, &g) != nil || g == 0 {
			return fmt.Errorf("generation must be positive")
		}
		id, _ := args["instance_id"].(string)
		if id != s.InstanceID(g) {
			return fmt.Errorf("instance id does not match spec and generation")
		}
	case "stop_instance":
		id, _ := args["instance_id"].(string)
		if id == "" || len(id) > 100 {
			return fmt.Errorf("instance_id required")
		}
	case "query_instances":
		return nil
	default:
		return fmt.Errorf("unknown instance command")
	}
	return nil
}
