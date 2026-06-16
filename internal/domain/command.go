package domain

import (
	"time"

	"github.com/google/uuid"
)

type VMCommand struct {
	CommandID uuid.UUID `json:"command_id"`
	VMID      uuid.UUID `json:"vm_id"`
	Action    string    `json:"action"` // "start" | "stop" | "delete"
	IssuedAt  time.Time `json:"issued_at"`
}

type DiskCommand struct {
	CommandID uuid.UUID `json:"command_id"`
	DiskID    uuid.UUID `json:"disk_id"`
	VMID      uuid.UUID `json:"vm_id"`
	Action    string    `json:"action"` // "start" | "stop" | "delete"
	IssuedAt  time.Time `json:"issued_at"`
}

type VMEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	CommandID  uuid.UUID `json:"command_id"`
	VMID       uuid.UUID `json:"vm_id"`
	Action     string    `json:"action"`
	Status     string    `json:"status"`          // "completed" | "failed"
	Error      string    `json:"error,omitempty"` // пусто при успехе
	OccurredAt time.Time `json:"occurred_at"`
}

type DiskEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	CommandID  uuid.UUID `json:"command_id"`
	DiskID     uuid.UUID `json:"disk_id"`
	VMID       uuid.UUID `json:"vm_id"`
	Action     string    `json:"action"`
	Status     string    `json:"status"`          // "completed" | "failed"
	Error      string    `json:"error,omitempty"` // пусто при успехе
	OccurredAt time.Time `json:"occurred_at"`
}
