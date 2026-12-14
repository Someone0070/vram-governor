// Package securedroutes defines the credential-bearing HTTP routes that must
// only be reachable over the TLS listener.
package securedroutes

const (
	AuthSession             = "/auth/session"
	CreateSession           = "POST /auth/session"
	DeleteSession           = "DELETE /auth/session"
	JoinNode                = "POST /api/v1/nodes/join"
	EnrollNode              = "POST /api/v1/nodes/enroll"
	CreateJoinCode          = "POST /admin/api/node-join-codes"
	ListJoinCodes           = "GET /admin/api/node-join-codes"
	RevokeJoinCode          = "POST /admin/api/node-join-codes/{code_hash}/revoke"
	PutCloudProvider        = "PUT /api/v1/admin/cloud-providers/{id}"
	DeleteCloudProvider     = "DELETE /api/v1/admin/cloud-providers/{id}"
	TestCloudProvider       = "POST /api/v1/admin/cloud-providers/{id}/test"
	CatalogCloudProvider    = "POST /api/v1/admin/cloud-providers/{id}/catalog"
	GrantCloudProvider      = "POST /api/v1/admin/cloud-providers/{id}/grant"
	CloudProviderCollection = "/api/v1/admin/cloud-providers"
	CloudProviderSubtree    = "/api/v1/admin/cloud-providers/"
	JoinCodesCollection     = "/admin/api/node-join-codes"
	JoinCodesSubtree        = "/admin/api/node-join-codes/"
)

// CorePatterns contains credential-bearing routes registered on the core.
func CorePatterns() []string {
	return []string{
		CreateSession,
		DeleteSession,
		JoinNode,
		EnrollNode,
		CreateJoinCode,
		ListJoinCodes,
		RevokeJoinCode,
		PutCloudProvider,
		DeleteCloudProvider,
		TestCloudProvider,
		CatalogCloudProvider,
		GrantCloudProvider,
	}
}

// Patterns adds broad protection for all methods on the session endpoint and
// write methods beneath the cloud-provider collection.
func Patterns() []string {
	return append(CorePatterns(), AuthSession, CloudProviderCollection, CloudProviderSubtree, JoinCodesCollection, JoinCodesSubtree)
}
