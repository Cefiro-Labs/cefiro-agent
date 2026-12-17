package rgwadmin

import (
	"context"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// target user as the executor read it just before a change.
type userState struct {
	user   admin.User
	system bool
	admin  bool
}

// readUser reads one user (users read) and the system and admin flags go-ceph
// drops, from the raw body the bounded transport kept.
func (s *session) readUser(ctx context.Context, uid string) (userState, error) {
	var got admin.User
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		got, e = a.GetUser(c, admin.User{ID: uid})
		return e
	})
	if err != nil {
		return userState{}, err
	}
	system, adminFlag, known := privilegeFlags(s.gc.userBody)
	if !known || got.ID != uid {
		return userState{}, refuse(api.CodeInvalidResponse, false)
	}
	return userState{user: got, system: system, admin: adminFlag}, nil
}

// guardWrite is criterion 37: before every write or remove the target user is
// read. A user the gateway privileges (system or admin flag) is never changed;
// a user holding any capability gets no new credential; a create over an
// existing id is refused before it is sent, and a create needs the read to say
// the user does not exist. It returns the state it read (nil for a create).
func (s *session) guardWrite(ctx context.Context, uid string) (*userState, error) {
	state, err := s.readUser(ctx, uid)
	if s.op == api.OpUserCreate {
		return nil, createGuard(err)
	}
	if err != nil {
		return nil, preReadFailure(err)
	}
	if state.system || state.admin {
		return nil, refuse(api.CodePrivilegedUser, true)
	}
	if api.IsCredentialOp(s.op) && len(state.user.Caps) > 0 {
		return nil, refuse(api.CodeCappedUser, true)
	}
	return &state, nil
}

// createGuard: the read must have answered NoSuchUser.
func createGuard(readErr error) error {
	if readErr == nil {
		return refuse(api.CodeUserExists, true)
	}
	if code, _ := CodeOf(readErr); code == api.CodeNoSuchUser {
		return nil
	}
	return preReadFailure(readErr)
}
