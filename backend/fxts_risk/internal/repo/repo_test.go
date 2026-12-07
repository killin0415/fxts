package repo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// No account IDs is not a request to reconcile the global book and must not
// even acquire a pool connection.
func TestEmptyScopedReadNeedsNoDatabase(t *testing.T) {
	db := new(DB)
	got, err := db.SnapshotAccounts(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, got.Accounts)
	require.Empty(t, got.Orders)
}
