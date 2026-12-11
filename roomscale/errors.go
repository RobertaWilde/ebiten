package roomscale

import "errors"

var (
	ErrRoomNotFound         = errors.New("roomscale: room not found")
	ErrInstanceNotFound     = errors.New("roomscale: instance not found")
	ErrPlacementConflict    = errors.New("roomscale: placement compare-and-swap conflict")
	ErrRoomExists           = errors.New("roomscale: room already exists on instance")
	ErrMigrating            = errors.New("roomscale: room is migrating")
	ErrRoomMigrated         = errors.New("roomscale: room has been migrated")
	ErrRoomClosed           = errors.New("roomscale: room is closed")
	ErrMigrationInProgress  = errors.New("roomscale: migration already in progress")
	ErrMigrationMismatch    = errors.New("roomscale: migration identity mismatch")
	ErrPlayerNotInRoom      = errors.New("roomscale: player is not a member of the room")
	ErrMissingCommandID     = errors.New("roomscale: command id is required for idempotent retry")
	ErrChecksum             = errors.New("roomscale: snapshot checksum mismatch")
	ErrNoAvailableInstance  = errors.New("roomscale: no non-draining instance is available")
	ErrSubmitRetryExhausted = errors.New("roomscale: command retry budget exhausted")
	ErrInvalidSimulation    = errors.New("roomscale: invalid simulation configuration")
)
