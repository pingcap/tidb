package main

import (
	"encoding/json"
	"fmt"

	"github.com/pingcap/tidb/pkg/ddl/ingest"
)

func main() {
	b, err := json.Marshal(ingest.JobReorgMeta{
		Checkpoint: &ingest.ReorgCheckpoint{
			PhysicalID: 112,
			Version:    ingest.JobCheckpointVersionCurrent,
		}})
	if err != nil {
		panic(err)
	}
	fmt.Println(string(b))
}
