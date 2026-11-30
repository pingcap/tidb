package main

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/meta/model"
)

func dump(version model.JobVersion, args *model.FlashbackClusterArgs) {
	job := &model.Job{Version: version, Type: model.ActionFlashbackCluster}
	job.FillArgs(args)
	bytes, err := job.Encode(true)
	if err != nil {
		panic(err)
	}
	decoded := &model.Job{}
	if err := decoded.Decode(bytes); err != nil {
		panic(err)
	}
	fmt.Printf("%s\n", decoded.RawArgs)
	got, err := model.GetFlashbackClusterArgs(decoded)
	if err != nil {
		panic(err)
	}
	fmt.Printf("# %T %v | %+v\n", got.PDScheduleValue["merge-schedule-limit"], got.PDScheduleValue == nil, *got)
}

func main() {
	submitted := &model.FlashbackClusterArgs{
		FlashbackTS:       451234567890123456,
		PDScheduleValue:   map[string]any{},
		EnableGC:          true,
		EnableAutoAnalyze: true,
		EnableTTLJob:      true,
	}
	running := &model.FlashbackClusterArgs{
		FlashbackTS:        451234567890123456,
		PDScheduleValue:    map[string]any{"merge-schedule-limit": float64(8)},
		EnableGC:           true,
		SuperReadOnly:      true,
		LockedRegionCnt:    3,
		StartTS:            451234567890123999,
		CommitTS:           451234567890124000,
		FlashbackKeyRanges: []model.KeyRange{{StartKey: []byte("m"), EndKey: []byte("n")}, {StartKey: []byte{0x74, 0x80, 0, 0}, EndKey: nil}},
	}
	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		dump(version, submitted)
		dump(version, running)
		dump(version, &model.FlashbackClusterArgs{})
	}
}
