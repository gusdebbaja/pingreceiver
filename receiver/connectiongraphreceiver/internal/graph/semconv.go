// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package graph // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/graph"

// Every name the receiver emits lives here, so that a rename after semantic
// convention review (or a schema-version switch) touches a single file.
//
// Entity event names follow the Entity Events spec (entity.state /
// entity.delete with entity.type, entity.id, entity.description,
// entity.report.interval, entity.relationships). The network.endpoint entity,
// the listens_on / connects_to relationships, network.scope.id,
// service.name.source and the network.dependency.* group are component-specific
// until they are accepted in semantic conventions.
const (
	eventEntityState  = "entity.state"
	eventEntityDelete = "entity.delete"
	eventDependency   = "network.dependency"

	attrEntityType           = "entity.type"
	attrEntityID             = "entity.id"
	attrEntityDescription    = "entity.description"
	attrEntityReportInterval = "entity.report.interval"
	attrEntityRelationships  = "entity.relationships"
	attrEntityDeleteReason   = "entity.delete.reason"
	attrRelationshipType     = "relationship.type"

	entityTypeProcess  = "process"
	entityTypeEndpoint = "network.endpoint"
	entityTypeHost     = "host"

	relListensOn  = "listens_on"
	relConnectsTo = "connects_to"
	relRunsOn     = "runs_on"

	deleteReasonExpired = "expired"

	attrHostID                = "host.id"
	attrProcessPID            = "process.pid"
	attrProcessCreationTime   = "process.creation.time"
	attrProcessExecutableName = "process.executable.name"
	attrProcessExecutablePath = "process.executable.path"
	attrProcessOwner          = "process.owner"
	attrServiceName           = "service.name"
	attrServiceNameSource     = "service.name.source"
	attrContainerID           = "container.id"
	attrK8sPodUID             = "k8s.pod.uid"

	attrNetworkTransport = "network.transport"
	attrNetworkType      = "network.type"
	attrNetworkScopeID   = "network.scope.id"
	attrServerAddress    = "server.address"
	attrServerPort       = "server.port"
	attrClientAddress    = "client.address"
	attrEndpointBind     = "network.endpoint.bind"

	attrDepDirection          = "network.dependency.direction"
	attrDepState              = "network.dependency.state"
	attrDepConnectionsCurrent = "network.dependency.connections.current"
	attrDepConnectionsPending = "network.dependency.connections.pending"
	attrDepFirstSeen          = "network.dependency.first_seen"
	attrDepLastSeen           = "network.dependency.last_seen"
	attrDepResolution         = "network.dependency.resolution"
	attrDepPartial            = "network.dependency.partial_attribution"

	// Peer process attributes, set when both ends are on this host.
	attrServerProcessPID     = "server.process.pid"
	attrServerProcessExeName = "server.process.executable.name"
	attrServerServiceName    = "server.service.name"
	attrClientProcessPID     = "client.process.pid"
	attrClientProcessExeName = "client.process.executable.name"
	attrClientServiceName    = "client.service.name"

	// Resource attributes of a workload's records.
	AttrK8sPodIP = "k8s.pod.ip"

	bindWildcard = "wildcard"
	bindSpecific = "specific"

	stateActive = "active"
	stateClosed = "closed"

	resolutionResolved   = "resolved"
	resolutionUnresolved = "unresolved"
)
