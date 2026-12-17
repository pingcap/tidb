package t

import (
	stderrors "errors"

	crdberrors "github.com/cockroachdb/errors" // want `import of "github.com/cockroachdb/errors" is not allowed: use github.com/pingcap/errors instead`
	"github.com/pkg/errors"                    // want `import of "github.com/pkg/errors" is not allowed: use github.com/pingcap/errors instead`
)

func use() []error {
	return []error{stderrors.New("allowed"), crdberrors.New("x"), errors.New("x")}
}
