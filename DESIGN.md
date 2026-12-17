# MidBox Console Design System (Porcelain Studio)

MidBox embeds multiple heterogeneous middleware engines (Redis, Kafka, Elasticsearch, MongoDB, S3, MQTT, SMTP, RabbitMQ, NATS, OTLP, plus planned PostgreSQL, MySQL, and Vector) inside a single binary. To keep the console coherent as engines scale, every workbench follows one shell topology, four composable layout primitives, and one visual token language.

## 1. Visual Language

- **Porcelain Light & Carbon Dark**: Neutral warm porcelain (`#f6f6f4` / `#ffffff`) in light mode and carbon charcoal (`#0c0c0e` / `#151519`) in dark mode, defined in `web/src/index.css`.
- **High-Contrast Chrome, Restrained Engine Accents**: Primary actions and active indicators always use `--accent` (near-black in light mode, near-white in dark mode). Each middleware has a single semantic accent token (`--engine-*`, registered in `web/src/workbenches/theme.ts`) used **only** for 6-8px identity dots and compact emblems — never full-bleed colored headers or banners.
- **Typography & Density**: System UI sans for chrome (`13.5px`), monospace + `tabular-nums` (`.tnum`) for ports, offsets, timings, keys, SQL, JSON, and metric tables.
- **Opaque Overlays**: Drawers (`SlideDrawer`) and modals (`Modal`) always render on solid `bg-surface` with `border-line-strong` and elevation shadow so underlying text never bleeds through.

## 2. Shell Topology

1. **Adaptive Global Navigation (`Sidebar.tsx`)**:
   - **Overview / Engine Catalog**: Expanded `220px` sidebar with workspace selector, full service list, data directory copy, and `⌘K` quick jump.
   - **Service Workbenches**: Automatically collapses to a `56px` Icon Rail (2-letter engine emblem + engine accent dot + live status dot + workspace switcher popover) to eliminate double-sidebar squeeze.
   - Users can override collapse/expand anytime via `⌘B` or the rail toggle button.
   - Mobile bottom navigation horizontally scrolls all registered services so adding new engines never hides items.
2. **Service Context Strip (`WorkbenchShell.tsx`)**:
   - Every middleware page wraps itself in `WorkbenchShell`, providing a uniform `50px` top bar: `[Engine Dot + Name + Status + AddrChip + SegmentedTabs]` on the left, `[Context Selector + Primary Actions + Configure Drawer + Restart/Stop]` on the right.
   - Stopped or errored services automatically render a uniform recovery card with `Configure` and `Start`.
3. **Slide-over Drawer (`SlideDrawer`)**:
   - All secondary forms and detail editors (Configure service, New/Edit Key, Produce Kafka message, Publish MQTT message, inspect a clicked table/stream row) slide in from the right (`380px` / `460px` / `560px`) without losing main workspace context.
4. **Collapsible Bottom Dock (`⌘J`)**:
   - Interactive scratchpads/REPLs (Redis CLI, Quick SQL, Quick REST/Produce) live in the resizable `WorkbenchShell` bottom dock, collapsing to a `36px` inline prompt strip when closed.

## 3. Four Standard Workbench Primitives

All middlewares compose from `web/src/components/workbench/`:

| Primitive | Purpose | Target Engines & Sub-views |
| :--- | :--- | :--- |
| **`SplitBrowser`** | Resizable virtualized explorer (`/` filter focus) + right inspector | Redis Keys, Mongo Collections, S3 Buckets/Objects, Mail Inbox (`smtp`), OTLP Metrics (`otlp`), PG/MySQL Tables & Schema |
| **`QueryStudio`** | Resizable editor (`⌘↵` run) + structured result pane (`Table / JSON / Raw`) | Elasticsearch Dev Console, Mongo Aggregation Pipeline, Fallback Raw Inspector, PG/MySQL SQL Editor |
| **`LiveStreamDeck`** | Channel/Topic explorer + live/paused append-only feed + row click -> `SlideDrawer` | Kafka Topics & Live Tail, MQTT Live Stream & Topic Tree, RabbitMQ Activity (`rabbitmq`), NATS Live Stream (`nats`), Redis Pub/Sub |
| **`ResourceTable`** | Full-width searchable table (`StructuredTable`) + row click -> `SlideDrawer` | Kafka Consumer Groups, MQTT Clients/Retained, ES Indices/Mappings, RabbitMQ Queues & Exchanges (`rabbitmq`), NATS Subs & Clients (`nats`), OTLP Traces & Logs (`otlp`), PG/MySQL Active Queries |

Shared data viewers (`JsonCodeBlock`, `KeyValueTable`, `StructuredTable`) live in `web/src/components/workbench/DataViewers.tsx`.

## 4. Standard Keyboard Shortcuts

- `⌘K` / `Ctrl+K` — Global Command Palette (switch view, workspace, start/stop/configure service)
- `⌘B` / `Ctrl+B` — Toggle Sidebar / Rail
- `⌘J` / `Ctrl+J` — Toggle Workbench Bottom Dock
- `/` — Focus explorer filter input (`SplitBrowser`)
- `⌘↵` / `Ctrl+↵` — Execute query (`QueryStudio`)
- `Esc` — Close topmost `SlideDrawer` or `Modal`

## 5. Checklist for Adding a New Middleware UI

1. Set `Workbench` in backend `core.ServiceMeta` (e.g., `"sql"` shared by PostgreSQL and MySQL).
2. Add engine visual entry (`shortCode`, `colorVar`, `icon`, `primitiveLabel`) in `web/src/workbenches/theme.ts` and `--engine-*` CSS variables in `web/src/index.css`.
3. Add the inline SVG brand logo in `web/src/components/EngineLogo.tsx`.
4. Register the lazy-loaded workbench in `web/src/workbenches/registry.ts`.
5. Build the workbench exclusively using `WorkbenchShell`, `SlideDrawer`, `DataViewers`, and the 4 primitives above.
