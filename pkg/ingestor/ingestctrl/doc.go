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
// Ingestor's resources and lifecycle live in ingestor.go; local.go adds the
// Backend facade. BackendConfig remains the public configuration facade;
// ingestion derives fresh settings from it, while engineManager keeps only
// local storage settings. The job pipeline and its shutdown ordering are documented
// beside regionJobPipeline.run in region_job_pipeline.go. The pipeline owns
// shared channel closure after its producers stop; job_producer.go prepares
// regions and holds each data batch until jobs acquire references.
// partition_range.go owns forced-partition range renewal and cleanup.
// region_job.go defines job state and
// reference ownership, job_scheduler.go dispatches and schedules retries, and
// job_worker.go owns worker handoffs and rescan references. job_executor.go
// drives write and ingest stages through standalone storage backends in
// job_worker_block.go and job_worker_object.go. job_generator.go scans regions
// for initial jobs and rescans; import_client.go manages classic RPC connections.
//
// Local storage is organized around its owners: engine_mgr.go manages engines,
// engine.go defines an Engine's lifecycle and data access, engine_ingest.go
// ingests queued SSTs into Pebble; its completion tracker publishes only the
// contiguous completed prefix and owns flush barriers. engine_writer.go buffers
// and submits input.
// engine_sst.go handles SST files, while engine_properties.go encodes and reads
// their range-size properties. duplicate.go coordinates per-table detection;
// duplicate_stream.go reads duplicate KVs and duplicate_controller.go exposes
// collection and resolution using resources borrowed from Backend.
package ingestctrl
