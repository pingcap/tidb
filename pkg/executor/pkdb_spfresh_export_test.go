package executor

// ResetSPFreshVectorSearchForTest resets global caches used by SPFresh vector
// search and status tests.
func ResetSPFreshVectorSearchForTest() {
	spfreshClusterIDCache.Store(0)
	spfreshRouter = &spfreshEndpointRouter{}
}
