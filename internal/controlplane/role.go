package controlplane

import "fmt"

type Role string

const (
	RoleFastPath   Role = "fastpath"
	RoleController Role = "controller"
	RoleAll        Role = "all"
)

func ParseRole(value string) (Role, error) {
	role := Role(value)
	switch role {
	case RoleFastPath, RoleController, RoleAll:
		return role, nil
	default:
		return "", fmt.Errorf("unsupported control-plane role %q (want fastpath, controller, or all)", value)
	}
}

func (r Role) RunsFastPath() bool { return r == RoleFastPath || r == RoleAll }

func (r Role) RunsControllers() bool { return r == RoleController || r == RoleAll }

// LeaderElection reports whether the role enables leader election by default.
// Both controller and co-located all default to leader election so scaling a
// Deployment above one replica is fail-safe out of the box; fastpath replicas
// remain multi-active.
func (r Role) LeaderElection() bool { return r == RoleController || r == RoleAll }
