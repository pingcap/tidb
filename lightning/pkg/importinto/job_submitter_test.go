// Copyright 2026 PingCAP, Inc.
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

package importinto_test

import (
	"context"
	"errors"
	"testing"

	"github.com/pingcap/tidb/lightning/pkg/importinto"
	"github.com/pingcap/tidb/pkg/importsdk"
	sdkmock "github.com/pingcap/tidb/pkg/importsdk/mock"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestJobSubmitterSubmitTable(t *testing.T) {
	const (
		s3SourceDirWithExternalID  = "s3://bucket/path?role-arn=arn&external-id=remove&External_ID=remove-too&external%5Fid=remove-encoded&region=us-east-1&endpoint=http%3A%2F%2Fminio%3A9000"
		s3ResourceParameters       = "endpoint=http%3A%2F%2Fminio%3A9000&region=us-east-1&role-arn=arn"
		ks3SourceDirWithExternalID = "ks3://bucket/path?external-id=remove&access-key=ak&secret-access-key=sk&region=us-east-1"
		ks3ResourceParameters      = "access-key=ak&region=us-east-1&secret-access-key=sk"
		ossSourceDirWithExternalID = "oss://bucket/path?external-id=remove&role-arn=arn&region=us-east-1"
		ossResourceParameters      = "region=us-east-1&role-arn=arn"
		gcsSourceDir               = "gcs://bucket/path?external-id=keep&external_id=keep-too&region=us-east-1"
	)

	s3Cfg := config.NewConfig()
	s3Cfg.Mydumper.SourceDir = s3SourceDirWithExternalID
	s3CfgWithStrip := config.NewConfig()
	s3CfgWithStrip.Mydumper.SourceDir = s3SourceDirWithExternalID
	s3CfgWithStrip.TikvImporter.StripS3ExternalIDForImportSQL = true
	ks3Cfg := config.NewConfig()
	ks3Cfg.Mydumper.SourceDir = ks3SourceDirWithExternalID
	ossCfg := config.NewConfig()
	ossCfg.Mydumper.SourceDir = ossSourceDirWithExternalID
	gcsCfg := config.NewConfig()
	gcsCfg.Mydumper.SourceDir = gcsSourceDir

	tests := []struct {
		name                string
		tableMeta           *importsdk.TableMeta
		cfg                 *config.Config
		setup               func(t *testing.T, mockSDK *sdkmock.MockSDK)
		wantErr             bool
		jobSubmitterOptions []importinto.JobSubmitterOption
	}{
		{
			name: "successful submission",
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			setup: func(_ *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).Return("IMPORT INTO ...", nil)
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
		{
			name: "generate sql error",
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			setup: func(_ *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).Return("", errors.New("gen error"))
			},
			wantErr: true,
		},
		{
			name: "submit job error",
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			setup: func(_ *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).Return("IMPORT INTO ...", nil)
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(0), errors.New("submit error"))
			},
			wantErr: true,
		},
		{
			name: "keep s3 external id unless nextgen sem is enabled",
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			cfg: s3Cfg,
			setup: func(t *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
						require.Equal(t, "role-arn=arn&external-id=remove&External_ID=remove-too&external%5Fid=remove-encoded&region=us-east-1&endpoint=http%3A%2F%2Fminio%3A9000", opts.ResourceParameters)
						require.Equal(t, s3SourceDirWithExternalID, s3Cfg.Mydumper.SourceDir)
						return "IMPORT INTO ...", nil
					})
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
		{
			name:                "sanitize s3 external id when enabled for import sql resource parameters",
			jobSubmitterOptions: []importinto.JobSubmitterOption{importinto.WithJobSubmitterStripS3ExternalIDForImportSQL(true)},
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			cfg: s3Cfg,
			setup: func(t *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
						require.Equal(t, s3ResourceParameters, opts.ResourceParameters)
						require.Equal(t, s3SourceDirWithExternalID, s3Cfg.Mydumper.SourceDir)
						return "IMPORT INTO ...", nil
					})
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
		{
			name: "sanitize s3 external id when config flag is enabled",
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			cfg: s3CfgWithStrip,
			setup: func(t *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
						require.Equal(t, s3ResourceParameters, opts.ResourceParameters)
						require.Equal(t, s3SourceDirWithExternalID, s3CfgWithStrip.Mydumper.SourceDir)
						return "IMPORT INTO ...", nil
					})
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
		{
			name:                "sanitize ks3 external id as s3 like resource parameters",
			jobSubmitterOptions: []importinto.JobSubmitterOption{importinto.WithJobSubmitterStripS3ExternalIDForImportSQL(true)},
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			cfg: ks3Cfg,
			setup: func(t *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
						require.Equal(t, ks3ResourceParameters, opts.ResourceParameters)
						return "IMPORT INTO ...", nil
					})
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
		{
			name:                "sanitize oss external id as s3 like resource parameters",
			jobSubmitterOptions: []importinto.JobSubmitterOption{importinto.WithJobSubmitterStripS3ExternalIDForImportSQL(true)},
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			cfg: ossCfg,
			setup: func(t *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
						require.Equal(t, ossResourceParameters, opts.ResourceParameters)
						require.Equal(t, ossSourceDirWithExternalID, ossCfg.Mydumper.SourceDir)
						return "IMPORT INTO ...", nil
					})
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
		{
			name: "keep non s3 resource parameters unchanged",
			tableMeta: &importsdk.TableMeta{
				Database: "db",
				Table:    "t1",
			},
			cfg: gcsCfg,
			setup: func(t *testing.T, mockSDK *sdkmock.MockSDK) {
				mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
						require.Equal(t, "external-id=keep&external_id=keep-too&region=us-east-1", opts.ResourceParameters)
						require.Equal(t, gcsSourceDir, gcsCfg.Mydumper.SourceDir)
						return "IMPORT INTO ...", nil
					})
				mockSDK.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(123), nil)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			mockSDK := sdkmock.NewMockSDK(ctrl)
			groupKey := "g1"
			cfg := tt.cfg
			if cfg == nil {
				cfg = config.NewConfig()
			}
			submitter := importinto.NewJobSubmitter(mockSDK, cfg, groupKey, log.L(), tt.jobSubmitterOptions...)

			tt.setup(t, mockSDK)
			job, err := submitter.SubmitTable(context.Background(), tt.tableMeta)
			if tt.wantErr {
				require.Error(t, err)
				require.Nil(t, job)
			} else {
				require.NoError(t, err)
				require.NotNil(t, job)
				require.Equal(t, int64(123), job.JobID)
				require.Equal(t, groupKey, job.GroupKey)
			}
		})
	}
}

func TestJobSubmitterGetGroupKey(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSDK := sdkmock.NewMockSDK(ctrl)
	logger := log.L()
	cfg := config.NewConfig()
	groupKey := "g1"

	submitter := importinto.NewJobSubmitter(mockSDK, cfg, groupKey, logger)
	require.Equal(t, groupKey, submitter.GetGroupKey())
	first := submitter.StartBatch()
	require.Regexp(t, `^lightning-[0-9a-f-]{36}$`, first)
	require.Equal(t, first, submitter.GetGroupKey())
	second := submitter.StartBatch()
	require.NotEqual(t, first, second)
	require.Equal(t, second, submitter.GetGroupKey())
}

func TestJobSubmitterSubmitTableLogRedaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSDK := sdkmock.NewMockSDK(ctrl)
	groupKey := "g1"
	logger, buffer := log.MakeTestLogger()
	submitter := importinto.NewJobSubmitter(mockSDK, config.NewConfig(), groupKey, logger)

	tableMeta := &importsdk.TableMeta{
		Database:     "db",
		Table:        "t1",
		WildcardPath: "s3://bucket/path/*.csv?access-key=ak&endpoint=http%3A%2F%2Fminio%3A9000&secret-access-key=sk",
	}
	rawSQL := "IMPORT INTO `db`.`t1` FROM '" + tableMeta.WildcardPath + "'"
	mockSDK.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).Return(rawSQL, nil)
	mockSDK.EXPECT().SubmitJob(gomock.Any(), rawSQL).Return(int64(123), nil)

	_, err := submitter.SubmitTable(context.Background(), tableMeta)
	require.NoError(t, err)

	out := buffer.String()
	require.Contains(t, out, "access-key=xxxxxx")
	require.Contains(t, out, "secret-access-key=xxxxxx")
	require.NotContains(t, out, "access-key=ak")
	require.NotContains(t, out, "secret-access-key=sk")
}
