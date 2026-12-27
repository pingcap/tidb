use crate::{
    util::{back_quote, double_quotes},
    BeginStmt, CompletionType, Expr, PrepareSource, SetResourceGroupStmt, SetSessionStatesStmt,
    SetStmt, UserSpec,
};

/// Session-scoped statements, grouped behind [`crate::Stmt::Session`].
#[derive(Debug, Clone, PartialEq)]
pub enum SessionStmt {
    /// `USE dbname`.
    Use(String),
    /// Go `ast.SetStmt`: user, system, `NAMES` and `CHARSET` assignments.
    Set(Box<SetStmt>),
    /// `SET PASSWORD [FOR user] = {'password' | PASSWORD('password')}
    /// [RETAIN CURRENT PASSWORD]`.
    ///
    /// This remains distinct from [`Self::Set`]: TiDB's parser preserves the
    /// target account and dual-password request in `ast.SetPwdStmt`, neither
    /// of which is a system-variable assignment.
    SetPassword(Box<SetPasswordStmt>),
    /// `SET ROLE {DEFAULT | NONE | ALL [EXCEPT role, ...] | role, ...}`.
    SetRole(Box<SetRoleStmt>),
    /// `SET DEFAULT ROLE {NONE | ALL | role, ...} TO user, ...`.
    SetDefaultRole(Box<SetDefaultRoleStmt>),
    /// `SET RESOURCE GROUP name`.
    SetResourceGroup(Box<SetResourceGroupStmt>),
    /// `SET SESSION_STATES 'serialized state'`.
    SetSessionStates(Box<SetSessionStatesStmt>),
    /// `PREPARE name FROM {'sql' | @var}`.
    Prepare {
        /// The statement name (restored back-quoted).
        name: String,
        /// The prepared SQL source — a string literal or user variable.
        source: PrepareSource,
    },
    /// `EXECUTE name [USING @v, ...]`.
    Execute {
        /// The prepared statement's name.
        name: String,
        /// Expressions listed by `USING`.
        ///
        /// TiDB's parser grammar produces user variables here, but the Go AST
        /// deliberately stores `[]ExprNode`: hand-built and rewritten trees
        /// may therefore contain any expression and must restore and visit it.
        using: Vec<Expr>,
    },
    /// `DEALLOCATE PREPARE name`.
    Deallocate(String),
    /// `BEGIN [OPTIMISTIC|PESSIMISTIC]` or `START TRANSACTION`.
    Begin(Box<BeginStmt>),
    /// `COMMIT` with its source completion mode.
    Commit(CompletionType),
    /// `ROLLBACK`, optionally to a savepoint, with its completion mode.
    Rollback {
        /// Savepoint name for `ROLLBACK TO`.
        savepoint: Option<String>,
        /// Transaction completion behavior.
        completion: CompletionType,
    },
    /// `SAVEPOINT name`.
    Savepoint(Box<String>),
    /// `RELEASE SAVEPOINT name`.
    ReleaseSavepoint(Box<String>),
}

impl SessionStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        match self {
            Self::Use(db) => {
                out.push_str("USE ");
                out.push_str(&back_quote(db));
            }
            Self::Set(set) => set.restore_into(out, context),
            Self::SetPassword(set_password) => set_password.restore_into(out),
            Self::SetRole(set_role) => set_role.restore_into(out),
            Self::SetDefaultRole(set_default_role) => set_default_role.restore_into(out),
            Self::SetResourceGroup(set_resource_group) => set_resource_group.restore_into(out),
            Self::SetSessionStates(set_session_states) => set_session_states.restore_into(out),
            Self::Prepare { name, source } => {
                out.push_str("PREPARE ");
                out.push_str(&back_quote(name));
                out.push_str(" FROM ");
                match source {
                    PrepareSource::Sql(sql) => {
                        // Go `PrepareStmt.Restore` refuses an empty SQL text.
                        if sql.is_empty() {
                            crate::format::note_restore_error("An error occurred while restore PrepareStmt");
                        }
                        out.push('\'');
                        out.push_str(&double_quotes(sql));
                        out.push('\'');
                    }
                    PrepareSource::Var(name) => {
                        out.push('@');
                        out.push_str(&back_quote(name));
                    }
                }
            }
            Self::Execute { name, using } => {
                out.push_str("EXECUTE ");
                out.push_str(&back_quote(name));
                if !using.is_empty() {
                    out.push_str(" USING ");
                    for (i, expression) in using.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        expression.restore_into_with_context(out, context);
                    }
                }
            }
            Self::Deallocate(name) => {
                out.push_str("DEALLOCATE PREPARE ");
                out.push_str(&back_quote(name));
            }
            Self::Begin(begin) => begin.restore_into(out),
            Self::Commit(completion) => {
                out.push_str("COMMIT");
                out.push_str(completion.sql());
            }
            Self::Rollback {
                savepoint,
                completion,
            } => {
                out.push_str("ROLLBACK");
                if let Some(savepoint) = savepoint {
                    out.push_str(" TO ");
                    out.push_str(savepoint);
                }
                out.push_str(completion.sql());
            }
            Self::Savepoint(name) => {
                out.push_str("SAVEPOINT ");
                out.push_str(name);
            }
            Self::ReleaseSavepoint(name) => {
                out.push_str("RELEASE SAVEPOINT ");
                out.push_str(name);
            }
        }
    }
}

/// One Go `auth.RoleIdentity` in a role-management statement.
///
/// CREATE ROLE constructs this through the strict `Rolename` grammar and
/// therefore always supplies `%` for an omitted host. SET ROLE instead uses
/// `parseUserAsRole`: projecting `CURRENT_USER` produces an empty role and an
/// empty host, whose Go restore is a single empty quoted name with no `@`.
#[derive(Debug, Clone, PartialEq)]
pub struct RoleIdentity {
    /// The decoded role name.
    pub role: String,
    /// The decoded host, `%` when it was omitted.
    pub host: String,
}

impl RoleIdentity {
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str(&back_quote(&self.role));
        if !self.host.is_empty() {
            out.push('@');
            out.push_str(&back_quote(&self.host));
        }
    }
}

/// The mutually exclusive selection modes accepted by `SET ROLE`.
///
/// Keeping the role lists inside their applicable variants makes invalid AST
/// states (for example `SET ROLE ALL` with an arbitrary role list) impossible
/// to construct.
#[derive(Debug, Clone, PartialEq)]
pub enum SetRoleSelection {
    /// Activate the account's default roles.
    Default,
    /// Activate no roles.
    None,
    /// Activate all granted roles.
    All,
    /// Activate every granted role except these roles.
    AllExcept(Vec<RoleIdentity>),
    /// Activate exactly these roles.
    Roles(Vec<RoleIdentity>),
}

/// The complete parser-visible payload of `SET ROLE`.
#[derive(Debug, Clone, PartialEq)]
pub struct SetRoleStmt {
    /// The role-selection request.
    pub selection: SetRoleSelection,
}

impl SetRoleStmt {
    fn restore_into(&self, out: &mut String) {
        out.push_str("SET ROLE");
        match &self.selection {
            SetRoleSelection::Default => out.push_str(" DEFAULT"),
            SetRoleSelection::None => out.push_str(" NONE"),
            SetRoleSelection::All => out.push_str(" ALL"),
            SetRoleSelection::AllExcept(roles) => {
                out.push_str(" ALL EXCEPT");
                restore_roles(out, roles);
            }
            SetRoleSelection::Roles(roles) => restore_roles(out, roles),
        }
    }
}

/// The mutually exclusive assignment modes accepted by `SET DEFAULT ROLE`.
#[derive(Debug, Clone, PartialEq)]
pub enum DefaultRoleSelection {
    /// Clear every default role.
    None,
    /// Make every granted role a default role.
    All,
    /// Make exactly these roles default roles.
    Roles(Vec<RoleIdentity>),
}

/// The complete parser-visible payload of `SET DEFAULT ROLE`.
#[derive(Debug, Clone, PartialEq)]
pub struct SetDefaultRoleStmt {
    /// The requested default-role selection.
    pub selection: DefaultRoleSelection,
    /// The accounts whose defaults change.
    pub users: Vec<UserSpec>,
}

impl SetDefaultRoleStmt {
    fn restore_into(&self, out: &mut String) {
        out.push_str("SET DEFAULT ROLE");
        match &self.selection {
            DefaultRoleSelection::None => out.push_str(" NONE"),
            DefaultRoleSelection::All => out.push_str(" ALL"),
            DefaultRoleSelection::Roles(roles) => restore_roles(out, roles),
        }
        out.push_str(" TO");
        for (index, user) in self.users.iter().enumerate() {
            out.push(' ');
            user.restore_into(out);
            if index + 1 != self.users.len() {
                out.push(',');
            }
        }
    }
}

fn restore_roles(out: &mut String, roles: &[RoleIdentity]) {
    for (index, role) in roles.iter().enumerate() {
        out.push(' ');
        role.restore_into(out);
        if index + 1 != roles.len() {
            out.push(',');
        }
    }
}

/// The complete parser-visible payload of `SET PASSWORD`.
///
/// `user: None` is TiDB's current-account form (`SET PASSWORD = ...`);
/// [`Some`] records the explicit `FOR` target, including `CURRENT_USER()`.
/// The executor deliberately rejects this payload until it has an
/// authentication/user catalog rather than pretending that a password update
/// was a session-variable change.
#[derive(Debug, Clone, PartialEq)]
pub struct SetPasswordStmt {
    /// The explicit target after `FOR`, if supplied.
    pub user: Option<UserSpec>,
    /// Decoded password text. Restore always uses a normal quoted literal.
    pub password: String,
    /// MySQL/TiDB dual-password request.
    pub retain_current_password: bool,
}

impl SetPasswordStmt {
    fn restore_into(&self, out: &mut String) {
        out.push_str("SET PASSWORD");
        if let Some(user) = &self.user {
            out.push_str(" FOR ");
            user.restore_into(out);
        }
        out.push_str("='");
        out.push_str(&double_quotes(&self.password));
        out.push('\'');
        if self.retain_current_password {
            out.push_str(" RETAIN CURRENT PASSWORD");
        }
    }

    /// Returns TiDB's password-redacted audit text.
    #[inline(never)] // seldom run: kept out of its hot caller
    pub fn secure_text(&self) -> String {
        let mut out = String::from("set password");
        if let Some(user) = &self.user {
            out.push_str(" for user ");
            if user.current_user {
                out.push_str("CURRENT_USER");
            } else {
                out.push_str(&user.user);
                out.push('@');
                out.push_str(&user.host);
            }
        }
        if self.retain_current_password {
            out.push_str(" RETAIN CURRENT PASSWORD");
        }
        out
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for SessionStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Use(field_0) => {
                let _ = field_0;
            }
            Self::Set(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetPassword(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetRole(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetDefaultRole(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetResourceGroup(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetSessionStates(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Prepare { name, source } => {
                if !crate::Visitable::accept(source, visitor) {
                    return false;
                }
                let _ = name;
                let _ = source;
            }
            Self::Execute { name, using } => {
                for value in using.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = name;
                let _ = using;
            }
            Self::Deallocate(field_0) => {
                let _ = field_0;
            }
            Self::Begin(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Commit(completion) => {
                if !crate::Visitable::accept(completion, visitor) {
                    return false;
                }
            }
            Self::Rollback {
                savepoint,
                completion,
            } => {
                if !crate::Visitable::accept(completion, visitor) {
                    return false;
                }
                let _ = savepoint;
            }
            Self::Savepoint(field_0) => {
                let _ = field_0;
            }
            Self::ReleaseSavepoint(field_0) => {
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Use(field_0) => {
                let _ = field_0;
            }
            Self::Set(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetPassword(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetRole(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetDefaultRole(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetResourceGroup(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetSessionStates(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Prepare { name, source } => {
                if !crate::Visitable::accept_ref(source, visitor) {
                    return false;
                }
                let _ = name;
                let _ = source;
            }
            Self::Execute { name, using } => {
                for value in using.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = name;
                let _ = using;
            }
            Self::Deallocate(field_0) => {
                let _ = field_0;
            }
            Self::Begin(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Commit(completion) => {
                if !crate::Visitable::accept_ref(completion, visitor) {
                    return false;
                }
            }
            Self::Rollback {
                savepoint,
                completion,
            } => {
                if !crate::Visitable::accept_ref(completion, visitor) {
                    return false;
                }
                let _ = savepoint;
            }
            Self::Savepoint(field_0) => {
                let _ = field_0;
            }
            Self::ReleaseSavepoint(field_0) => {
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for RoleIdentity {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { role, host } = self;
        let _ = role;
        let _ = host;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { role, host } = self;
        let _ = role;
        let _ = host;
        visitor.leave(self)
    }
}

impl crate::Visitable for SetRoleSelection {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Default => {}
            Self::None => {}
            Self::All => {}
            Self::AllExcept(field_0) => {
                for value in field_0.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
            Self::Roles(field_0) => {
                for value in field_0.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Default => {}
            Self::None => {}
            Self::All => {}
            Self::AllExcept(field_0) => {
                for value in field_0.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
            Self::Roles(field_0) => {
                for value in field_0.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for SetRoleStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { selection } = self;
        if !crate::Visitable::accept(selection, visitor) {
            return false;
        }
        let _ = selection;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { selection } = self;
        if !crate::Visitable::accept_ref(selection, visitor) {
            return false;
        }
        let _ = selection;
        visitor.leave(self)
    }
}

impl crate::Visitable for DefaultRoleSelection {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::None => {}
            Self::All => {}
            Self::Roles(field_0) => {
                for value in field_0.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::None => {}
            Self::All => {}
            Self::Roles(field_0) => {
                for value in field_0.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for SetDefaultRoleStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { selection, users } = self;
        if !crate::Visitable::accept(selection, visitor) {
            return false;
        }
        for value in users.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        let _ = selection;
        let _ = users;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { selection, users } = self;
        if !crate::Visitable::accept_ref(selection, visitor) {
            return false;
        }
        for value in users.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        let _ = selection;
        let _ = users;
        visitor.leave(self)
    }
}

impl crate::Visitable for SetPasswordStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            user,
            password,
            retain_current_password,
        } = self;
        if let Some(value) = user.as_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        let _ = user;
        let _ = password;
        let _ = retain_current_password;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            user,
            password,
            retain_current_password,
        } = self;
        if let Some(value) = user.as_ref() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        let _ = user;
        let _ = password;
        let _ = retain_current_password;
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
