package dispatchrepo

import (
	"encoding/json"
	"fmt"

	"github.com/donutnomad/tenuto/protocol"
)

func activityWorkerVersionRowToWorker(row *ActivityWorkerVersionPO) (protocol.ActivityWorkerVersion, error) {
	var contracts []protocol.ActivityContract
	if len(row.ContractsJSON) > 0 {
		if err := json.Unmarshal(row.ContractsJSON, &contracts); err != nil {
			return protocol.ActivityWorkerVersion{}, fmt.Errorf("activity worker version %s/%s/%s contracts: %w", row.Namespace, row.Identity, row.BuildID, err)
		}
	}
	return protocol.ActivityWorkerVersion{
		Contracts:       contracts,
		Namespace:       protocol.NormalizeNamespace(row.Namespace),
		App:             row.App,
		Identity:        row.Identity,
		BuildID:         row.BuildID,
		TaskQueues:      []string{row.TaskQueue},
		ActivityTypes:   []string{row.ActivityType},
		Default:         row.IsDefault,
		Weight:          row.Weight,
		HeartbeatTTL:    row.HeartbeatTTL,
		LastHeartbeatAt: row.LastHeartbeatAt,
		ExpiresAt:       row.ExpiresAt,
	}, nil
}
