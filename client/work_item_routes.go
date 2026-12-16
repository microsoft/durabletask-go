package client

import (
	"strings"

	"github.com/microsoft/durabletask-go/task"
)

// taskRoutes mirrors how the task registry resolves a name and version (see
// resolveTaskRegistration in package task). Automatic filters can't express
// it when a kind has a wildcard ("*") registration: a versioned name doesn't
// fall back to the wildcard for an unregistered version. With such a
// registration the worker sends no filters (see workItemFiltersToProto), so
// it must reject those work items itself rather than fail them as not found.
type taskRoutes struct {
	orchestrators map[string]map[string]struct{}
	activities    map[string]map[string]struct{}
}

func newTaskRoutes(snapshot task.TaskRegistrySnapshot) *taskRoutes {
	orchestrators := taskRouteKind(snapshot.Orchestrators)
	activities := taskRouteKind(snapshot.Activities)
	if orchestrators == nil && activities == nil {
		return nil
	}
	return &taskRoutes{orchestrators: orchestrators, activities: activities}
}

// taskRouteKind returns name -> versions, both lowercased, or nil when the
// kind has no wildcard registration and its filters already route it.
func taskRouteKind(registrations []task.TaskRegistration) map[string]map[string]struct{} {
	routes := make(map[string]map[string]struct{}, len(registrations))
	for _, registration := range registrations {
		name := strings.ToLower(registration.Name)
		if routes[name] == nil {
			routes[name] = make(map[string]struct{})
		}
		routes[name][strings.ToLower(registration.Version)] = struct{}{}
	}
	if _, ok := routes["*"]; !ok {
		return nil
	}
	return routes
}

func (r *taskRoutes) resolves(orchestration bool, name, version string) bool {
	if r == nil {
		return true
	}
	routes := r.activities
	if orchestration {
		routes = r.orchestrators
	}
	if routes == nil {
		return true
	}
	name, version = strings.ToLower(name), strings.ToLower(version)
	if strings.TrimSpace(version) == "" {
		version = ""
	}
	if versions, ok := routes[name]; ok && name != "*" {
		return resolvesVersion(versions, version)
	}
	return resolvesVersion(routes["*"], version)
}

func resolvesVersion(versions map[string]struct{}, version string) bool {
	if _, ok := versions[version]; ok {
		return true
	}
	if version == "" {
		return false
	}
	for registered := range versions {
		if registered != "" {
			return false
		}
	}
	_, unversioned := versions[""]
	return unversioned
}

// matchesTaskWorkItemFilters reports whether the worker accepts an
// orchestration or activity work item.
func (w *TaskHubGrpcWorker) matchesTaskWorkItemFilters(orchestration bool, name, version string) bool {
	return matchesWorkItemFilters(w.options.workItemFilters, orchestration, name, version) &&
		w.options.autoTaskRoutes.resolves(orchestration, name, version)
}
