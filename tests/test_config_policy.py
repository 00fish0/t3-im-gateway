from t3_im_gateway.config import GatewayConfig, load_config
from t3_im_gateway.models import Platform, RoleName
from t3_im_gateway.policy import PolicyEngine


def test_config_expands_values_without_overriding_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("GATEWAY_TEST_OWNER", "fixture-owner")
    (tmp_path / ".env").write_text("GATEWAY_TEST_OWNER=ignored\n")
    path = tmp_path / "config.yaml"
    path.write_text(
        'feishu:\n  owner_ids: ["${GATEWAY_TEST_OWNER}"]\n'
        't3:\n  guest_project: "${GATEWAY_TEST_PROJECT:-Examples}"\n'
    )
    config = load_config(path)
    assert config.feishu.owner_ids == ["fixture-owner"]
    assert config.t3.guest_project == "Examples"


def test_platform_roles_group_authorization_and_commands():
    config = GatewayConfig(
        feishu={"owner_ids": ["owner"], "guest_ids": ["guest"], "allowed_group_ids": ["group"]},
        weixin={"owner_ids": ["wx-owner"], "guest_ids": ["wx-guest"]},
    )
    policy = PolicyEngine(config)
    assert policy.resolve_role(Platform.FEISHU, "owner") == RoleName.OWNER
    assert policy.resolve_role(Platform.FEISHU, "guest") == RoleName.GUEST
    assert policy.resolve_role(Platform.FEISHU, "wx-guest") is None
    assert policy.resolve_role(Platform.WEIXIN, "wx-guest") == RoleName.GUEST
    assert policy.is_group_allowed(Platform.FEISHU, "group", RoleName.GUEST)
    assert not policy.is_group_allowed(Platform.FEISHU, "other", RoleName.OWNER)
    assert not policy.is_group_allowed(Platform.FEISHU, "group", None)
    assert not policy.is_group_allowed(Platform.WEIXIN, "group", RoleName.OWNER)
    assert policy.can_run_command(RoleName.OWNER, "/use")
    assert policy.can_run_command(RoleName.GUEST, " /HeLp ")
    assert not policy.can_run_command(RoleName.GUEST, "/helper")
    config.feishu.allow_groups = False
    assert not policy.is_group_allowed(Platform.FEISHU, "group", RoleName.OWNER)


def test_query_only_prompt_includes_custom_and_group_context():
    policy = PolicyEngine(GatewayConfig(
        roles={"guest": {"policy_mode": "query_only", "system_prefix": "Answer in Chinese."}},
    ))
    prompt = policy.format_prompt_for_role(
        RoleName.GUEST, "What changed?", sender_name="Alice", is_group=True, quoted_text="Earlier message",
    )
    assert "Read-only query mode" in prompt
    assert "Do not edit files" in prompt
    assert "Answer in Chinese." in prompt
    assert "Alice" in prompt
    assert "> Earlier message" in prompt
    assert prompt.endswith("What changed?")
    assert policy.format_prompt_for_role(RoleName.OWNER, "Hello") == "Hello"
    assert policy.can_run_command(RoleName.OWNER, "/stop")
