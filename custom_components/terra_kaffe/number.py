"""Number controls for Terra Kaffe."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from homeassistant.components.number import (
    NumberDeviceClass,
    NumberEntity,
    NumberEntityDescription,
    NumberMode,
)
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .coordinator import TerraKaffeConfigEntry, TerraKaffeDataUpdateCoordinator
from .entity import TerraKaffeEntity
from .twin import format_grind, parse_grind, to_int


@dataclass(frozen=True, kw_only=True)
class TerraKaffeNumberDescription(NumberEntityDescription):
    """Describes a Terra Kaffe number entity."""

    path: str
    read_fn: Any = to_int
    write_fn: Any = int


NUMBERS: tuple[TerraKaffeNumberDescription, ...] = (
    TerraKaffeNumberDescription(
        key="grind_setting",
        translation_key="grind_setting",
        path="levels.grind",
        native_min_value=1,
        native_max_value=5,
        native_step=1,
        mode=NumberMode.SLIDER,
        read_fn=parse_grind,
        write_fn=format_grind,
        entity_category=EntityCategory.CONFIG,
    ),
    TerraKaffeNumberDescription(
        key="water_hardness",
        translation_key="water_hardness",
        path="levels.water_hardness",
        native_min_value=1,
        native_max_value=4,
        native_step=1,
        mode=NumberMode.SLIDER,
        entity_category=EntityCategory.CONFIG,
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TerraKaffeConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Terra Kaffe number entities."""
    coordinator = entry.runtime_data
    twin = coordinator.data.twin if coordinator.data else {}
    async_add_entities(
        TerraKaffeNumber(coordinator, description)
        for description in NUMBERS
        if description.path in twin
    )


class TerraKaffeNumber(TerraKaffeEntity, NumberEntity):
    """A writable numeric setting on the machine."""

    entity_description: TerraKaffeNumberDescription

    def __init__(
        self,
        coordinator: TerraKaffeDataUpdateCoordinator,
        description: TerraKaffeNumberDescription,
    ) -> None:
        """Initialize the number entity."""
        super().__init__(coordinator, description.key)
        self.entity_description = description

    @property
    def native_value(self) -> float | None:
        """Return the current value."""
        raw = self.coordinator.data.twin.get(self.entity_description.path)
        value = self.entity_description.read_fn(raw)
        return float(value) if value is not None else None

    async def async_set_native_value(self, value: float) -> None:
        """Set the value on the machine."""
        await self.coordinator._write(
            self.entity_description.path,
            self.entity_description.write_fn(value),
        )
        await self.coordinator.async_request_refresh()
