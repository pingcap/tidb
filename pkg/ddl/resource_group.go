// Copyright 2022 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ddl

import (
	"context"
	"math"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/resourcegroup"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	rg "github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	kvutil "github.com/tikv/client-go/v2/util"
	"go.uber.org/zap"
)

const (
	defaultInfosyncTimeout = 5 * time.Second
	ruPerTiDBCore          = uint64(5000)

	// FIXME: this is a workaround for the compatibility, format the error code.
	alreadyExists = "already exists"
)

func onCreateResourceGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetResourceGroupArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	groupInfo := args.RGInfo
	groupInfo.State = model.StateNone
	if args.CheckRURate || args.CheckMinRURate {
		groups, err := jobCtx.metaMut.ListResourceGroups()
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		if err := checkResourceGroupQuota(jobCtx.stepCtx, groups, groupInfo, args.CheckMinRURate, args.RURateIsUnlimited); err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
	}

	// check if resource group value is valid and convert to proto format.
	protoGroup, err := resourcegroup.NewGroupFromOptions(groupInfo.Name.L, groupInfo.ResourceGroupSettings)
	if err != nil {
		logutil.DDLLogger().Warn("convert to resource group failed", zap.Error(err))
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	switch groupInfo.State {
	case model.StateNone:
		// none -> public
		groupInfo.State = model.StatePublic
		err := jobCtx.metaMut.AddResourceGroup(groupInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}

		ctx, cancel := context.WithTimeout(jobCtx.stepCtx, defaultInfosyncTimeout)
		defer cancel()
		err = infosync.AddResourceGroup(ctx, protoGroup)
		if err != nil {
			logutil.DDLLogger().Warn("create resource group failed", zap.String("group-name", groupInfo.Name.L), zap.Error(err))
			// TiDB will add the group to the resource manager when it bootstraps.
			// here order to compatible with keyspace mode TiDB to skip the exist error with default group.
			if !strings.Contains(err.Error(), alreadyExists) || groupInfo.Name.L != rg.DefaultResourceGroupName {
				return ver, errors.Trace(err)
			}
		}
		job.SchemaID = groupInfo.ID
		ver, err = updateSchemaVersion(jobCtx, job)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Finish this job.
		job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
		return ver, nil
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStackByArgs("resource_group", groupInfo.State)
	}
}

func onAlterResourceGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetResourceGroupArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	alterGroupInfo := args.RGInfo

	metaMut := jobCtx.metaMut
	oldGroup, err := checkResourceGroupExist(metaMut, job, alterGroupInfo.ID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if args.CheckRURate || args.CheckMinRURate {
		groups, err := metaMut.ListResourceGroups()
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		targetUnlimited := isUnlimitedRURate(alterGroupInfo.ResourceGroupSettings)
		if args.CheckRURate {
			targetUnlimited = args.RURateIsUnlimited
		}
		if err := checkResourceGroupQuota(jobCtx.stepCtx, groups, alterGroupInfo, args.CheckMinRURate, targetUnlimited); err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
	}

	// check if resource group value is valid and convert to proto format.
	protoGroup, err := resourcegroup.NewGroupFromOptions(alterGroupInfo.Name.L, alterGroupInfo.ResourceGroupSettings)
	if err != nil {
		logutil.DDLLogger().Warn("convert to resource group failed", zap.Error(err))
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	newGroup := *oldGroup
	newGroup.ResourceGroupSettings = alterGroupInfo.ResourceGroupSettings

	// TODO: check the group validation
	err = metaMut.UpdateResourceGroup(&newGroup)
	if err != nil {
		return ver, errors.Trace(err)
	}

	err = infosync.ModifyResourceGroup(context.TODO(), protoGroup)
	if err != nil {
		logutil.DDLLogger().Warn("update resource group failed", zap.Error(err))
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	// Finish this job.
	job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
	return ver, nil
}

func checkResourceGroupExist(t *meta.Mutator, job *model.Job, groupID int64) (*model.ResourceGroupInfo, error) {
	groupInfo, err := t.GetResourceGroup(groupID)
	if err == nil {
		return groupInfo, nil
	}
	if infoschema.ErrResourceGroupNotExists.Equal(err) {
		job.State = model.JobStateCancelled
	}
	return nil, err
}

func onDropResourceGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	metaMut := jobCtx.metaMut
	groupInfo, err := checkResourceGroupExist(metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	// TODO: check the resource group not in use.
	switch groupInfo.State {
	case model.StatePublic:
		// public -> none
		// resource group not influence the correctness of the data, so we can directly remove it.
		groupInfo.State = model.StateNone
		err = metaMut.DropResourceGroup(groupInfo.ID)
		if err != nil {
			return ver, errors.Trace(err)
		}
		err = infosync.DeleteResourceGroup(context.TODO(), groupInfo.Name.L)
		if err != nil {
			return ver, errors.Trace(err)
		}
		ver, err = updateSchemaVersion(jobCtx, job)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Finish this job.
		job.FinishDBJob(model.JobStateDone, model.StateNone, ver, nil)
	default:
		err = dbterror.ErrInvalidDDLState.GenWithStackByArgs("resource_group", groupInfo.State)
	}
	return ver, errors.Trace(err)
}

func buildResourceGroup(oldGroup *model.ResourceGroupInfo, options []*ast.ResourceGroupOption) (*model.ResourceGroupInfo, error) {
	groupInfo := &model.ResourceGroupInfo{Name: oldGroup.Name, ID: oldGroup.ID, ResourceGroupSettings: model.NewResourceGroupSettings()}
	if oldGroup.ResourceGroupSettings != nil {
		*groupInfo.ResourceGroupSettings = *oldGroup.ResourceGroupSettings
	}
	for _, opt := range options {
		err := SetDirectResourceGroupSettings(groupInfo, opt)
		if err != nil {
			return nil, err
		}
	}
	groupInfo.ResourceGroupSettings.Adjust()
	return groupInfo, nil
}

// SetDirectResourceGroupSettings tries to set the ResourceGroupSettings.
func SetDirectResourceGroupSettings(groupInfo *model.ResourceGroupInfo, opt *ast.ResourceGroupOption) error {
	resourceGroupSettings := groupInfo.ResourceGroupSettings
	switch opt.Tp {
	case ast.ResourceRURate:
		return SetDirectResourceGroupRUSecondOption(resourceGroupSettings, opt.UintValue, opt.BoolValue)
	case ast.ResourceMinRURate:
		resourceGroupSettings.MinRURate = opt.UintValue
	case ast.ResourcePriority:
		resourceGroupSettings.Priority = opt.UintValue
	case ast.ResourceUnitCPU:
		resourceGroupSettings.CPULimiter = opt.StrValue
	case ast.ResourceUnitIOReadBandwidth:
		resourceGroupSettings.IOReadBandwidth = opt.StrValue
	case ast.ResourceUnitIOWriteBandwidth:
		resourceGroupSettings.IOWriteBandwidth = opt.StrValue
	case ast.ResourceBurstableOpiton:
		// Some about BurstLimit(b):
		//   - If b == 0, that means the limiter is unlimited capacity. default use in resource controller (burst with a rate within a unlimited capacity).
		//   - If b < 0, that means the limiter is unlimited capacity and fillrate(r) is ignored, can be seen as r == Inf (burst with a inf rate within a unlimited capacity).
		//   - If b > 0, that means the limiter is limited capacity. (current not used).
		limit := int64(0)
		if opt.BoolValue {
			limit = -1
		}
		resourceGroupSettings.BurstLimit = limit
	case ast.ResourceGroupRunaway:
		if len(opt.RunawayOptionList) == 0 {
			resourceGroupSettings.Runaway = nil
		} else {
			resourceGroupSettings.Runaway = &model.ResourceGroupRunawaySettings{}
		}
		for _, opt := range opt.RunawayOptionList {
			if err := SetDirectResourceGroupRunawayOption(resourceGroupSettings, opt); err != nil {
				return err
			}
		}
	case ast.ResourceGroupBackground:
		if groupInfo.Name.L != rg.DefaultResourceGroupName {
			// FIXME: this is a temporary restriction, so we don't add a error-code for it.
			return errors.New("unsupported operation. Currently, only the default resource group support change background settings")
		}
		if len(opt.BackgroundOptions) == 0 {
			resourceGroupSettings.Background = nil
		}
		resourceGroupSettings.Background = &model.ResourceGroupBackgroundSettings{}

		for _, opt := range opt.BackgroundOptions {
			if err := SetDirectResourceGroupBackgroundOption(resourceGroupSettings, opt); err != nil {
				return err
			}
		}
	default:
		return errors.Trace(errors.New("unknown resource unit type"))
	}
	return nil
}

// SetDirectResourceGroupRUSecondOption tries to set ru second part of the ResourceGroupSettings.
func SetDirectResourceGroupRUSecondOption(resourceGroupSettings *model.ResourceGroupSettings, intVal uint64, unlimited bool) error {
	if unlimited {
		resourceGroupSettings.RURate = uint64(math.MaxInt32)
		resourceGroupSettings.BurstLimit = -1
	} else {
		resourceGroupSettings.RURate = intVal
	}
	return nil
}

// SetDirectResourceGroupRunawayOption tries to set runaway part of the ResourceGroupSettings.
func SetDirectResourceGroupRunawayOption(resourceGroupSettings *model.ResourceGroupSettings, opt *ast.ResourceGroupRunawayOption) error {
	settings := resourceGroupSettings.Runaway
	switch opt.Tp {
	case pmodel.RunawayRule:
		switch opt.RuleOption.Tp {
		case ast.RunawayRuleExecElapsed:
			// because execute time won't be too long, we use `time` pkg which does not support to parse unit 'd'.
			dur, err := time.ParseDuration(opt.RuleOption.ExecElapsed)
			if err != nil {
				return err
			}
			settings.ExecElapsedTimeMs = uint64(dur.Milliseconds())
		case ast.RunawayRuleProcessedKeys:
			settings.ProcessedKeys = opt.RuleOption.ProcessedKeys
		case ast.RunawayRuleRequestUnit:
			settings.RequestUnit = opt.RuleOption.RequestUnit
		}
	case pmodel.RunawayAction:
		settings.Action = opt.ActionOption.Type
		settings.SwitchGroupName = opt.ActionOption.SwitchGroupName.String()
	case pmodel.RunawayWatch:
		settings.WatchType = opt.WatchOption.Type
		if dur := opt.WatchOption.Duration; len(dur) > 0 {
			dur, err := time.ParseDuration(dur)
			if err != nil {
				return err
			}
			settings.WatchDurationMs = dur.Milliseconds()
		} else {
			settings.WatchDurationMs = 0
		}
	default:
		return errors.Trace(errors.New("unknown runaway option type"))
	}
	return nil
}

// SetDirectResourceGroupBackgroundOption set background configs of the ResourceGroupSettings.
func SetDirectResourceGroupBackgroundOption(resourceGroupSettings *model.ResourceGroupSettings, opt *ast.ResourceGroupBackgroundOption) error {
	switch opt.Type {
	case ast.BackgroundOptionTaskNames:
		jobTypes, err := parseBackgroundJobTypes(opt.StrValue)
		if err != nil {
			return err
		}
		resourceGroupSettings.Background.JobTypes = jobTypes
	case ast.BackgroundUtilizationLimit:
		if opt.UintValue == 0 || opt.UintValue > 100 {
			return errors.Trace(errors.New("invalid background resource utilization limit, the valid range is (0, 100]"))
		}
		resourceGroupSettings.Background.ResourceUtilLimit = opt.UintValue
	default:
		return errors.Trace(errors.New("unknown background option type"))
	}
	return nil
}

func parseBackgroundJobTypes(t string) ([]string, error) {
	if len(t) == 0 {
		return []string{}, nil
	}

	segs := strings.Split(t, ",")
	res := make([]string, 0, len(segs))
	for _, s := range segs {
		ty := strings.ToLower(strings.TrimSpace(s))
		if len(ty) > 0 {
			if !slices.Contains(kvutil.ExplicitTypeList, ty) {
				return nil, infoschema.ErrResourceGroupInvalidBackgroundTaskName.GenWithStackByArgs(ty)
			}
			res = append(res, ty)
		}
	}
	return res, nil
}

func checkResourceGroupValidation(groupInfo *model.ResourceGroupInfo) error {
	_, err := resourcegroup.NewGroupFromOptions(groupInfo.Name.L, groupInfo.ResourceGroupSettings)
	return err
}

func resourceGroupQuotaOptions(options []*ast.ResourceGroupOption) (checkRURate, checkMinRURate, ruRateIsUnlimited bool) {
	for _, option := range options {
		switch option.Tp {
		case ast.ResourceRURate:
			checkRURate = true
			ruRateIsUnlimited = option.BoolValue
		case ast.ResourceMinRURate:
			checkMinRURate = true
		}
	}
	return checkRURate, checkMinRURate, ruRateIsUnlimited
}

func checkResourceGroupQuota(
	ctx context.Context,
	groups []*model.ResourceGroupInfo,
	target *model.ResourceGroupInfo,
	checkAllGroups bool,
	targetUnlimited bool,
) error {
	if target.Name.L == rg.DefaultResourceGroupName {
		if checkAllGroups {
			return errors.New("setting MIN_RU_PER_SEC for the default resource group is not supported")
		}
		return nil
	}

	return validateResourceGroupQuota(groups, target, getMaxRU(ctx), checkAllGroups, targetUnlimited)
}

func validateResourceGroupQuota(
	groups []*model.ResourceGroupInfo,
	target *model.ResourceGroupInfo,
	maxRU uint64,
	checkAllGroups bool,
	targetUnlimited bool,
) error {
	effectiveGroups := make([]*model.ResourceGroupInfo, 0, len(groups)+1)
	targetFound := false
	for _, group := range groups {
		if group.Name.L == target.Name.L {
			effectiveGroups = append(effectiveGroups, target)
			targetFound = true
			continue
		}
		effectiveGroups = append(effectiveGroups, group)
	}
	if !targetFound {
		effectiveGroups = append(effectiveGroups, target)
	}
	if target.ResourceGroupSettings != nil && !targetUnlimited && target.MinRURate > target.RURate {
		return errors.Errorf("MIN_RU_PER_SEC %d exceeds RU_PER_SEC %d for resource group '%s'", target.MinRURate, target.RURate, target.Name.O)
	}

	totalMinRU := uint64(0)
	for _, group := range effectiveGroups {
		if group.Name.L == rg.DefaultResourceGroupName || group.ResourceGroupSettings == nil {
			continue
		}
		if group.MinRURate > maxRU-totalMinRU {
			return errors.Errorf("total MIN_RU_PER_SEC exceeds the maximum RU %d", maxRU)
		}
		totalMinRU += group.MinRURate
	}

	for _, group := range effectiveGroups {
		if group.Name.L == rg.DefaultResourceGroupName || group.ResourceGroupSettings == nil {
			continue
		}
		if !checkAllGroups && group.Name.L != target.Name.L {
			continue
		}

		unlimited := isUnlimitedRURate(group.ResourceGroupSettings)
		if group.Name.L == target.Name.L {
			unlimited = targetUnlimited
		}
		if unlimited {
			continue
		}
		if group.MinRURate > group.RURate {
			return errors.Errorf("MIN_RU_PER_SEC %d exceeds RU_PER_SEC %d for resource group '%s'", group.MinRURate, group.RURate, group.Name.O)
		}

		otherMinRU := totalMinRU - group.MinRURate
		availableRU := maxRU - otherMinRU
		if group.RURate > availableRU {
			return errors.Errorf("RU_PER_SEC %d exceeds the available RU %d for resource group '%s'", group.RURate, availableRU, group.Name.O)
		}
	}
	return nil
}

func isUnlimitedRURate(settings *model.ResourceGroupSettings) bool {
	return settings != nil && settings.RURate == uint64(math.MaxInt32)
}

func getMaxRU(ctx context.Context) uint64 {
	serverCount := 1
	serverInfo, err := infosync.GetAllServerInfo(ctx)
	if err == nil && len(serverInfo) > 0 {
		serverCount = len(serverInfo)
	}
	return calculateMaxRU(serverCount, runtime.GOMAXPROCS(0))
}

func calculateMaxRU(serverCount, cpuCount int) uint64 {
	if serverCount < 1 {
		serverCount = 1
	}
	if cpuCount < 1 {
		cpuCount = 1
	}
	if uint64(cpuCount) > math.MaxUint64/ruPerTiDBCore {
		return math.MaxUint64
	}
	perServer := uint64(cpuCount) * ruPerTiDBCore
	if uint64(serverCount) > math.MaxUint64/perServer {
		return math.MaxUint64
	}
	return uint64(serverCount) * perServer
}
