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

// Package ingestctrl coordinates ingestion of sorted key-value data into TiKV.
//
// Ingestor handles region preparation, write and ingest requests, rate limits,
// and retries without owning local engine storage. Backend embeds an Ingestor
// and adds an engineManager for local Pebble engines, SST writers, and duplicate
// detection. Both local Engine and globalsort.Engine supply sorted data through
// engineapi.Engine. The controller turns that data into region jobs whose
// references keep the data alive through writing, ingestion, and retries.
//
// Callers retain ownership of the PD client passed to NewIngestor or NewBackend,
// and of external engines passed to IngestExternalEngine. Ingestor.Close releases
// its own clients and buffer pool. Backend.Close first releases local engines and
// its lazily created duplicate-check client, then closes the embedded Ingestor;
// the shared buffer pool must outlive the local engines that borrow it.
//
// The job pipeline and its shutdown ordering are documented beside doImport in
// local.go. Job transitions and retry scheduling are in region_job.go, while
// job_worker.go implements the write and ingest stages for each storage mode.
package ingestctrl
