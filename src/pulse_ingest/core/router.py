import importlib
from dataclasses import dataclass
from pathlib import Path

import yaml

from pulse_ingest.storage.state_db import BronzeStateDB


@dataclass
class ProviderConfig:
    name: str
    adapter_path: str
    branch: str
    enabled: bool
    credit_cap: float
    extra: dict


class ProviderRouter:
    """Config-driven provider router enforcing sustainable/burst branches and credit caps."""

    def __init__(self, config_path: Path) -> None:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        self.default_mode: str = raw.get("default_mode", "sustainable_only")
        self.post_harvest_order: list[str] = raw.get("routing", {}).get("post_harvest_order", [])
        self.seed_discovery_order: list[str] = raw.get("routing", {}).get("seed_discovery_order", [])
        self.providers: dict[str, ProviderConfig] = {}

        for name, cfg in (raw.get("providers") or {}).items():
            branch = cfg.get("branch", "sustainable")
            cap = float(
                cfg.get("monthly_credit_cap")
                if branch == "sustainable"
                else cfg.get("lifetime_credit_cap", 0.0)
            )
            self.providers[name] = ProviderConfig(
                name=name,
                adapter_path=cfg["adapter"],
                branch=branch,
                enabled=bool(cfg.get("enabled", True)),
                credit_cap=cap,
                extra={k: v for k, v in cfg.items() if k not in {"adapter", "branch", "enabled", "monthly_credit_cap", "lifetime_credit_cap"}},
            )

    def instantiate_adapter(self, name: str):
        cfg = self.providers[name]
        module_name, cls_name = cfg.adapter_path.split(":", 1)
        module = importlib.import_module(module_name)
        cls = getattr(module, cls_name)
        kwargs = {}
        if "dataset_id" in cfg.extra:
            kwargs["dataset_id"] = cfg.extra["dataset_id"]
        return cls(**kwargs)

    def get_eligible_harvesters(
        self, db: BronzeStateDB, branch_filter: str = "sustainable"
    ) -> list[tuple[ProviderConfig, object]]:
        eligible: list[tuple[ProviderConfig, object]] = []
        for name in self.post_harvest_order:
            cfg = self.providers.get(name)
            if not cfg or not cfg.enabled:
                continue
            if branch_filter == "sustainable" and cfg.branch != "sustainable":
                continue
            if branch_filter == "burst" and cfg.branch != "burst":
                continue
            used = db.get_vendor_credits_used(cfg.name, cfg.branch)
            if cfg.credit_cap > 0 and used >= cfg.credit_cap:
                continue
            adapter = self.instantiate_adapter(name)
            if adapter.is_configured():
                eligible.append((cfg, adapter))
        return eligible
