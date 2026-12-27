"""Application-supplied identity, deny-by-default tool authorization and approvals."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
import hashlib
from types import MappingProxyType

from .core import _json


def _identifier(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 128:
        raise ValueError("invalid identity or rule identifier")
    return value


@dataclass(frozen=True)
class Principal:
    tenant: str
    subject: str
    roles: frozenset[str]

    def __post_init__(self):
        _identifier(self.tenant)
        _identifier(self.subject)
        if not isinstance(self.roles, frozenset):
            raise ValueError("roles must be a frozenset")
        for role in self.roles:
            _identifier(role)


@dataclass(frozen=True)
class ToolRule:
    tool: str
    roles: frozenset[str]
    tenant_arg: str | None = None
    max_int: tuple[str, int] | None = None
    approver_roles: frozenset[str] = frozenset()

    def __post_init__(self):
        _identifier(self.tool)
        if not isinstance(self.roles, frozenset) or not self.roles:
            raise ValueError("explicit permitted roles required")
        if not isinstance(self.approver_roles, frozenset):
            raise ValueError("invalid approver roles")
        for role in self.roles | self.approver_roles:
            _identifier(role)
        if self.tenant_arg is not None:
            _identifier(self.tenant_arg)
        if self.max_int is not None:
            if (not isinstance(self.max_int, tuple) or len(self.max_int) != 2
                    or type(self.max_int[1]) is not int or self.max_int[1] < 0):
                raise ValueError("invalid integer bound")
            _identifier(self.max_int[0])


class Decision(str, Enum):
    ALLOW = "allow"
    DENY = "deny"
    APPROVAL = "approval"


@dataclass(frozen=True)
class Authorization:
    decision: Decision
    reason: str


def argument_digest(args):
    return hashlib.sha256(_json(args).encode()).hexdigest()


class SecurityPolicy:
    """Immutable-by-interface rule catalog; no authority inferred from prompt text."""
    def __init__(self, principal: Principal, rules: list[ToolRule], *,
                 approval_ttl_seconds: int = 300):
        if not isinstance(principal, Principal):
            raise ValueError("trusted principal required")
        if type(approval_ttl_seconds) is not int or not 1 <= approval_ttl_seconds <= 86400:
            raise ValueError("invalid approval TTL")
        indexed = {rule.tool: rule for rule in rules}
        if len(indexed) != len(rules):
            raise ValueError("duplicate tool rule")
        self._principal = principal
        self._rules = MappingProxyType(indexed)
        self._ttl = approval_ttl_seconds

    @property
    def principal(self):
        return self._principal

    @property
    def approval_ttl_seconds(self):
        return self._ttl

    def authorize(self, tool, args):
        rule = self._rules.get(tool)
        if rule is None:
            return Authorization(Decision.DENY, "NO_RULE")
        if not self.principal.roles.intersection(rule.roles):
            return Authorization(Decision.DENY, "ROLE_DENIED")
        if rule.tenant_arg is not None:
            target = args.get(rule.tenant_arg)
            if type(target) is not str or target != self.principal.tenant:
                return Authorization(Decision.DENY, "TENANT_DENIED")
        if rule.max_int is not None:
            field, maximum = rule.max_int
            value = args.get(field)
            if type(value) is not int or not 0 <= value <= maximum:
                return Authorization(Decision.DENY, "ARGUMENT_DENIED")
        if rule.approver_roles:
            return Authorization(Decision.APPROVAL, "HUMAN_APPROVAL_REQUIRED")
        return Authorization(Decision.ALLOW, "RULE_ALLOWED")

    def can_review(self, tool, reviewer):
        rule = self._rules.get(tool)
        return (isinstance(reviewer, Principal) and rule is not None
                and reviewer.tenant == self.principal.tenant
                and reviewer.subject != self.principal.subject
                and bool(reviewer.roles.intersection(rule.approver_roles)))

    def fingerprint(self):
        principal = {"tenant": self.principal.tenant, "subject": self.principal.subject,
                     "roles": sorted(self.principal.roles)}
        rules = []
        for rule in sorted(self._rules.values(), key=lambda r: r.tool):
            data = asdict(rule)
            data["roles"] = sorted(rule.roles)
            data["approver_roles"] = sorted(rule.approver_roles)
            rules.append(data)
        return argument_digest({"principal": principal, "rules": rules,
                                "ttl": self._ttl})
