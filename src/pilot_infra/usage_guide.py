"""One business guide shared by the settings page and generated Markdown."""

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

CATALOG = Path(__file__).with_name("usage_guide.json")
CONFIGURATION_ERRORS = (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.DatabaseError)


def catalog():
    return json.loads(CATALOG.read_text(encoding="utf-8"))


def settings_page(root, endpoint, role, locale="zh", *, read_assets=None):
    """Serve the Owner's reference pages even when the task store cannot open."""
    if role != "owner":
        raise ValueError("Settings pages require authenticated Owner")
    guide = _current_guide(root, locale, read_assets)
    if endpoint == "guide":
        return guide
    if endpoint == "architecture":
        from .architecture import architecture_with_configuration

        return architecture_with_configuration(guide["configuration"], locale)
    raise ValueError("Unknown settings page")


def current_guide(infra, locale="zh"):
    return _current_guide(infra.root, locale, infra.assets.read)


def recipe_ids(rows):
    if not isinstance(rows, list):
        raise ValueError("Invalid recipe list")
    identifiers = {row["id"] for row in rows}
    if not all(isinstance(identifier, str) and identifier for identifier in identifiers):
        raise ValueError("Invalid recipe ID")
    return identifiers


def readonly_database(path):
    if not path.is_file() or path.resolve() != path:
        raise ValueError("Invalid database location")
    return closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.5))


def fleet_counts(path):
    with readonly_database(path) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assets = db.execute("SELECT COUNT(*) FROM fleet_assets").fetchone()[0] if "fleet_assets" in tables else 0
        stacks = db.execute("SELECT COUNT(*) FROM fleet_stacks").fetchone()[0] if "fleet_stacks" in tables else 0
        nodes = (sum(json.loads(row[0]).get("enabled") is True for row in db.execute("SELECT data FROM fleet_executors"))
                 if "fleet_executors" in tables else 0)
        return assets, stacks, nodes


def _current_guide(root, locale, read_assets):
    value = catalog()
    warnings = []
    fleet_database = root / ".local/resources/registry.sqlite3"
    try:
        if read_assets is None:
            from .engine_source import catalog as source_profiles
            from .store import AssetRegistry

            registry = AssetRegistry(root)
            assets = (registry.read() if registry.path.exists() or fleet_database.exists()
                      else {"engine_source_profiles": source_profiles(root)})
        else:
            assets = read_assets()
        for field in ("machines", "models", "images", "engine_source_profiles"):
            rows = assets.get(field, [])
            if not isinstance(rows, list) or not all(isinstance(row, dict) and isinstance(row.get("id"), str) for row in rows):
                raise ValueError("Invalid registered asset list")
    except CONFIGURATION_ERRORS:
        assets = {"machines": [], "models": [], "images": [], "engine_source_profiles": []}
        warnings.append("推理资产配置暂不可读取，登记条件待核对。")
    builds = set()
    build_warning = "独立工作区执行器配置暂不可读取，启用条件待核对。"
    try:
        path = root / ".local/workbench-profiles.json"
        if path.exists():
            builds = recipe_ids(json.loads(path.read_text(encoding="utf-8"))["profiles"])
    except CONFIGURATION_ERRORS:
        warnings.append(build_warning)
    try:
        database = root / "runs/pilot-infra/infra.sqlite3"
        if database.exists():
            with readonly_database(database) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE name='software_recipes'").fetchone():
                    saved = [json.loads(row[0]) for row in db.execute("SELECT data FROM software_recipes")]
                    builds.update(recipe_ids(saved))
                    builds.difference_update(row["id"] for row in saved if row.get("retired"))
    except CONFIGURATION_ERRORS:
        if build_warning not in warnings:
            warnings.append(build_warning)
    machines = assets.get("machines", [])
    models, images = assets.get("models", []), assets.get("images", [])
    recipes = assets.get("engine_source_profiles", [])
    serving = bool(assets.get("ready"))
    engine = serving and any(p.get("image_id") in {i["id"] for i in images} for p in recipes)
    node_assets = stack_recipes = nodes = 0
    if fleet_database.exists():
        try:
            node_assets, stack_recipes, nodes = fleet_counts(fleet_database)
        except CONFIGURATION_ERRORS:
            warnings.append("节点资产配置暂不可读取，登记条件待核对。")
    agent_models = []
    try:
        from pilot_core.config import host_settings

        settings = host_settings(root)
        if settings and settings["applied_revision"] > 0:
            agent_models = [
                {"label": m["display_name"], "vision": m["vision"], "enabled": m["enabled"]}
                for m in settings["applied"]["models"]
            ]
    except CONFIGURATION_ERRORS:
        warnings.append("控制模型目录暂不可读取，图片能力需核对已应用配置。")
    vision = any(m["vision"] and m["enabled"] for m in agent_models)
    gates = {
        "always": {
            "state": "available",
            "label": "已实现",
            "note": "操作入口按任务状态和权限显示。",
        },
        "serving": {
            "state": "registered" if serving else "unconfigured",
            "label": "已登记推理条件" if serving else "需先登记推理条件",
            "note": "需登记模型、环境和可执行服务器；任务仍须审阅和验收。",
        },
        "engine": {
            "state": "registered" if engine else "unconfigured",
            "label": "已登记源码配方" if engine else "需先登记匹配配方",
            "note": "源码配方必须与登记引擎环境匹配，加载前另行审阅制品。",
        },
        "workbench": {
            "state": "registered" if builds else "unconfigured",
            "label": "已登记软件配方" if builds else "需先登记软件配方",
            "note": "登记不代表通道可达；无执行器时没有创建入口。",
        },
        "fleet": {
            "state": "registered" if nodes else "unconfigured",
            "label": "已登记节点执行器" if nodes else "需启用节点执行器",
            "note": "上次核验和登记不能替代当前连接、资源、审批或GPU业务验收。",
        },
        "vision": {
            "state": "registered" if vision else "unconfigured",
            "label": "已登记图片模型" if vision else "需先添加图片模型",
            "note": "在模型设置保存同步支持图片的API，并在输入框选择；能力声明和连接测试不代表识图质量已验收。",
        },
    }
    # Project only public labels and quotas, never private paths or credentials.
    configuration = {
        "checked_at": datetime.now(UTC).isoformat(),
        "models": [str(i.get("label", i.get("id", ""))) for i in models],
        "engines": [str(i.get("label", i.get("id", ""))) for i in images],
        "engine_recipes": [str(i.get("label", i.get("id", ""))) for i in recipes],
        "cpu_executors": len(builds),
        "node_executors": nodes,
        "agent_models": agent_models,
        "node_assets": node_assets,
        "stack_recipes": stack_recipes,
        "execution_quotas": [
            {
                "server": str(m.get("label", m.get("id", ""))),
                "gpu_ids": m.get("allowed_gpu_ids", []),
                "executor_registered": bool(m.get("executor_available")),
            }
            for m in machines
        ],
        "warnings": warnings,
    }
    if locale == "en":
        from .localization import english_product_copy

        value = english_product_copy(value)
        gates = english_product_copy(gates)
        # Names, quotas and other registered values belong to the user.
        configuration["warnings"] = english_product_copy(warnings)
    return {
        **value,
        "configuration": configuration,
        "features": [{**item, "availability": gates[item["gate"]]} for item in value["features"]],
    }


def markdown():
    value = catalog()
    lines = [
        "# Pilot 当前指南",
        "",
        f"说明更新：{value['updated_at']}。本文件与 Web「设置 → 使用说明」来自同一业务目录。",
        "",
        value["intro"],
        "",
        value["configuration_note"],
        "",
        "## 从需求到交付",
        "",
    ]
    lines += [f"{i}. {step}" for i, step in enumerate(value["quick_start"], 1)]
    environment = value.get("environment_setup")
    if environment:
        lines += ["", "## " + environment["title"], "", environment["summary"], ""]
        lines += [f"{i}. {step}" for i, step in enumerate(environment["steps"], 1)]
        lines += ["", "边界：", ""] + ["- " + limit for limit in environment["limits"]]
    for group in value["groups"]:
        lines += ["", "## " + group["title"], ""]
        for item in value["features"]:
            if item["group"] != group["id"]:
                continue
            lines += ["### " + item["title"], "", item["summary"], "", "入口：" + item["entry"], ""]
            workflow = item.get("workflow")
            if workflow:
                lines += [
                    "典型场景：" + workflow["scenario"],
                    "",
                    "执行者：" + workflow["actors"],
                    "",
                    "资源来源：",
                    "",
                ]
                lines += ["- " + row for row in workflow["resources"]]
                lines += ["", "操作流程：", ""]
            if item["gate"] == "engine":
                lines += ["启用条件：匹配的引擎源码配方及可执行推理资产已登记。", ""]
            elif item["gate"] == "workbench":
                lines += [
                    "启用条件：可达的 CPU 执行器与固定配方已登记；无配置时不提供创建入口。",
                    "",
                ]
            elif item["gate"] == "serving":
                lines += ["启用条件：模型、引擎环境与可执行服务器已登记，任务获准后执行。", ""]
            elif item["gate"] == "fleet":
                lines += [
                    "启用条件：目标节点持久执行器已配置并核验；登记不代表当前可连或业务已验收。",
                    "",
                ]
            lines += [f"{i}. {step}" for i, step in enumerate(item["steps"], 1)]
            if workflow:
                for key, label in [
                    ("decisions", "需要你决定的地方"),
                    ("outputs", "交付结果"),
                    ("failure", "失败与恢复"),
                ]:
                    lines += ["", label + "：", ""] + ["- " + row for row in workflow[key]]
            if item.get("roles"):
                lines += [
                    "",
                    "默认协作：" + item["default_strategy"] + "。",
                    "",
                    "| 角色 | 使用场景 | 职责 | 默认行为 |",
                    "|---|---|---|---|",
                ]
                lines += [
                    "| "
                    + " | ".join(role[k] for k in ("title", "when", "responsibility", "default"))
                    + " |"
                    for role in item["roles"]
                ]
                lines += ["", "策略：", ""] + ["- " + row for row in item["strategies"]]
                lines += ["", "程序与历史角色：", ""] + [
                    "- " + row for row in item["support_components"]
                ]
            if item.get("example"):
                lines += ["", "示例需求：", "", "> " + item["example"]]
            lines += ["", "边界：", ""] + ["- " + limit for limit in item["limits"]]
    lines += ["", "## 尚未完成的能力", ""] + ["- " + limit for limit in value["pending"]]
    lines += [
        "",
        "## 当前配置与证据",
        "",
        "静态文档列出业务范围，服务器、模型、执行器及设备配额以 Web 打开说明时读取的当前配置为准。登记状态不是连通、权限批准或业务通过。",
        "",
        "各项能力的验证进展和下一步工作见[项目计划](PLAN.md)。组件分工见[架构说明](ARCHITECTURE.md)。"
        "管理节点和核对试跑结果见[服务器、资源与权限](PILOT_RESOURCES_AND_AUTHORITY.md)，"
        "构建和验收引擎制品见[引擎源码修改与制品交付](#引擎源码修改与制品交付)。",
    ]
    return "\n".join(lines) + "\n"
