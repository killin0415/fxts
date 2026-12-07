package wire

import (
	"encoding/json"
	"fmt"
	"time"
	"uuid"
)

// Event is one fx.trades message: the answer to a command, published by the
// service that executed it and read by whoever sent it and by whoever keeps its own
// view of the book.
//
// Money inside the data block is an Amount, so it leaves as the fixed-scale string
// and reads back as the exact decimal — a JSON float would re-round the value the
// executor just wrote to Postgres.
//
// AccountID is absent when the payload could not be read at all. There is no
// account to name then, and the zero UUID would read as an account that exists, so
// the field is a pointer: nil means "no account could be named", and it is dropped
// from the JSON rather than sent as zeroes.
type Event struct {
	SchemaVersion int             `json:"schema_version"`
	CommandID     uuid.UUID       `json:"command_id"`
	CommandType   string          `json:"command_type"`
	Source        string          `json:"source"`
	AccountID     *uuid.UUID      `json:"account_id,omitempty"`
	Timestamp     int64           `json:"timestamp"`
	Status        Status          `json:"status"`
	ErrorCode     string          `json:"error_code,omitempty"`
	Error         string          `json:"error,omitempty"`
	Data          json.RawMessage `json:"data,omitempty"`
}

// NewEvent builds the event that answers a command. data is the block for this
// command type — a PlaceOrderData, a CloseData, an AccountData — and is encoded
// here, so an event never carries a data block that could not be encoded.
//
// A zero accountID means no account could be named, which is a fact the reader has
// to be able to tell apart from an account whose id happens to be all zeroes.
func NewEvent(c Command, accountID uuid.UUID, at time.Time, data any) (Event, error) {
	var raw json.RawMessage
	if data != nil {
		b, err := json.Marshal(data)
		if err != nil {
			return Event{}, err
		}
		raw = b
	}
	version := c.SchemaVersion
	if version == 0 {
		version = SchemaVersion
	}
	e := Event{
		SchemaVersion: version,
		CommandID:     c.CommandID,
		CommandType:   string(c.CommandType),
		Source:        c.Source,
		Timestamp:     at.UnixNano(),
		Status:        StatusOK,
		Data:          raw,
	}
	if accountID != (uuid.UUID{}) {
		id := accountID
		e.AccountID = &id
	}
	return e, nil
}

// RejectedEvent reports a business rejection: the command was well-formed and the
// market, the account or the caller's own data refused it. accountID may be zero
// when the payload could not be read at all.
func RejectedEvent(c Command, accountID uuid.UUID, at time.Time, r Reject) (Event, error) {
	e, err := NewEvent(c, accountID, at, nil)
	if err != nil {
		return Event{}, err
	}
	e.Status = StatusRejected
	e.ErrorCode = string(r.Code)
	e.Error = r.Message
	return e, nil
}

// FailedEvent reports an infrastructure failure: the executor's own storage or
// transport refused the command after retrying it. Replaying it may well succeed,
// which is the whole difference from a rejection.
func FailedEvent(c Command, accountID uuid.UUID, at time.Time, cause error) (Event, error) {
	e, err := NewEvent(c, accountID, at, nil)
	if err != nil {
		return Event{}, err
	}
	e.Status = StatusFailed
	e.ErrorCode = string(CodeInternal)
	e.Error = cause.Error()
	return e, nil
}

// Marshal renders the event as an fx.trades message.
func (e Event) Marshal() ([]byte, error) { return json.Marshal(e) }

// ParseEvent decodes one fx.trades message.
//
// command_id is required: it is the deduplication key, and an event that cannot be
// keyed is an event that cannot be applied without double-counting. Everything else
// is as permissive as the executor is, so a message one service accepts is a message
// every service accepts. An unknown schema_version is refused the same way a command
// envelope refuses one.
func ParseEvent(data []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return Event{}, Rejectf(CodeValidation, "event is not valid JSON: %v", err)
	}
	if e.SchemaVersion != 0 && e.SchemaVersion != SchemaVersion {
		return Event{}, fmt.Errorf("%w: %d, this service speaks %d", ErrSchemaVersion, e.SchemaVersion, SchemaVersion)
	}
	if e.CommandID == (uuid.UUID{}) {
		return Event{}, Rejectf(CodeValidation, "command_id is required")
	}
	if !CommandTypes[e.CommandType] {
		return Event{}, Rejectf(CodeUnknownCommand, "unknown command_type %q", e.CommandType)
	}
	if !KnownStatuses[e.Status] {
		return Event{}, Rejectf(CodeValidation, "status must be OK, REJECTED or FAILED, got %q", string(e.Status))
	}
	return e, nil
}

// Code returns the event's error code, empty when the event is OK.
func (e Event) Code() Code { return Code(e.ErrorCode) }

// Account returns the account the event names, and whether one could be named at
// all. A reader that needs an id must decide what to do when there is none rather
// than defaulting to the zero UUID.
func (e Event) Account() (uuid.UUID, bool) {
	if e.AccountID == nil {
		return uuid.UUID{}, false
	}
	return *e.AccountID, true
}

// PlaceOrderData reads the data block of an OK PLACE_ORDER event.
//
// balance_after and quota_after are absent by design: several orders in one batch
// can touch the same account, and only the last row's post-state would be reportable
// without a second read. So a place moves no balance — it only adds a position.
//
// A data block that names no order or no symbol, or carries a price of zero, is
// refused rather than applied: a reader that applied it would hold a position with no
// id to close and a value of nothing, which is a view of the book it cannot correct.
func (e Event) PlaceOrderData() (PlaceOrderData, error) {
	var d PlaceOrderData
	if err := json.Unmarshal(e.Data, &d); err != nil {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data is not readable: %v", err)
	}
	if d.OrderID == "" || d.Symbol == "" {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data needs order_id and symbol")
	}
	if d.Amount <= 0 || d.Amount > MaxAmount {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data amount %d is out of range", d.Amount)
	}
	if !d.OrderQuote.IsPositive() || !d.Margin.IsPositive() {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data prices must be positive")
	}
	return d, nil
}

// CloseData reads the data block of an OK CLOSE_ORDER or FORCE_CLOSE event.
//
// balance_change is the signed realized PnL for this close, not a change to
// apply blindly to a snapshot. balance_after and quota_after are absent when
// a replay is answered from the close row alone; absent is different from zero.
// Risk reads the current account and open orders after a valid notification.
func (e Event) CloseData() (CloseData, error) {
	var d CloseData
	if err := json.Unmarshal(e.Data, &d); err != nil {
		return d, Rejectf(CodeValidation, "close data is not readable: %v", err)
	}
	if d.CloseID == "" || d.OrderID == "" || d.Symbol == "" {
		return d, Rejectf(CodeValidation, "close data needs close_id, order_id and symbol")
	}
	if !d.CloseQuote.IsPositive() {
		return d, Rejectf(CodeValidation, "close data close_quote must be positive")
	}
	return d, nil
}

// AccountData reads the data block of CREATE_ACCOUNT, UPDATE_BALANCE or
// DELETE_ACCOUNT. A balance movement replay reports the receipt's original
// absolute post-state, which may no longer be the current account state.
// Zero balance and zero quota are valid; an account ID is required.
func (e Event) AccountData() (AccountData, error) {
	var d AccountData
	if err := json.Unmarshal(e.Data, &d); err != nil {
		return d, Rejectf(CodeValidation, "account data is not readable: %v", err)
	}
	if d.AccountID == "" {
		return d, Rejectf(CodeValidation, "account data needs account_id")
	}
	return d, nil
}

// PlaceOrderData is the data block of an OK PLACE_ORDER event.
type PlaceOrderData struct {
	OrderID    string `json:"order_id"`
	Symbol     string `json:"symbol"`
	Side       string `json:"side"`
	Amount     int64  `json:"amount"`
	OrderQuote Amount `json:"order_quote"`
	Margin     Amount `json:"margin"`
}

// CloseData is the data block of an OK CLOSE_ORDER or FORCE_CLOSE event.
type CloseData struct {
	CloseID        string  `json:"close_id"`
	OrderID        string  `json:"order_id"`
	Symbol         string  `json:"symbol"`
	CloseQuote     Amount  `json:"close_quote"`
	BalanceChange  Amount  `json:"balance_change"`
	MarginReturned Amount  `json:"margin_returned"`
	BalanceAfter   *Amount `json:"balance_after,omitempty"`
	QuotaAfter     *Amount `json:"quota_after,omitempty"`
}

// AccountData is the data block for CREATE_ACCOUNT, UPDATE_BALANCE and
// DELETE_ACCOUNT.
type AccountData struct {
	AccountID    string  `json:"account_id"`
	BalanceAfter Amount  `json:"balance_after"`
	QuotaAfter   Amount  `json:"quota_after"`
	Delta        *Amount `json:"delta,omitempty"`
	Duplicate    bool    `json:"duplicate,omitempty"`
}
