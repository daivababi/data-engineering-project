from datetime import datetime, timezone
from html import escape
from math import atan2, cos, degrees, radians, sin, sqrt
from zoneinfo import ZoneInfo

import folium
from branca.element import MacroElement
from folium.plugins import Fullscreen
from folium.template import Template
import pandas as pd
import psycopg2
import streamlit as st
from streamlit_folium import st_folium
from db import query
from st_aggrid import AgGrid, GridOptionsBuilder, JsCode

MAP_HEIGHT = 460
st.set_page_config(page_title="Tartu Bus Map", layout="wide")
# Table under live map
st.markdown(
    f"""
    <style>
    iframe[title="streamlit_folium.st_folium"] {{
        height: {MAP_HEIGHT}px !important;
        min-height: {MAP_HEIGHT}px !important;
    }}
    </style>
    """,
    unsafe_allow_html=True,
)

FRESH_SECONDS = 60
MAX_DISPLAY_AGE_SECONDS = 5 * 60
MAP_HEIGHT = 420
STATUS_MIN_SAMPLES = 1 # or 2 if you want to require at least two samples to determine speed and direction
STATUS_MIN_SPAN_SECONDS = 10
STOPPED_SPEED_KMH = 3
DRIVING_SPEED_KMH = 5
DELAY_MAX_AGE_SECONDS = 20 * 60
ESTONIA_TIMEZONE = ZoneInfo("Europe/Tallinn")

DELAY_COLORS = {
    "on_time": "#25854a",  # green
    "moderate": "#e0a800",  # yellow
    "severe": "#d93025",  # red
    "unknown": "#737b84",  # gray
}

BUS_COLUMNS = [
    "label",
    "latitude",
    "longitude",
    "device_id",
    "observed_at",
    "route",
    "service_date",
    "gtfs_trip_id",
    "sample_rank",
    "last_stop_name",
    "last_stop_sequence",
    "delay_minutes",
    "last_arrival_at",
]


def distance_and_bearing(start_lat, start_lon, end_lat, end_lon):
    """Return great-circle distance in meters and bearing clockwise from north."""
    lat1, lon1, lat2, lon2 = map(
        radians, (start_lat, start_lon, end_lat, end_lon)
    )
    delta_lat = lat2 - lat1
    delta_lon = lon2 - lon1
    haversine = (
        sin(delta_lat / 2) ** 2
        + cos(lat1) * cos(lat2) * sin(delta_lon / 2) ** 2
    )
    distance = 6_371_000 * 2 * atan2(sqrt(haversine), sqrt(1 - haversine))
    y = sin(delta_lon) * cos(lat2)
    x = cos(lat1) * sin(lat2) - sin(lat1) * cos(lat2) * cos(delta_lon)
    bearing = (degrees(atan2(y, x)) + 360) % 360
    return distance, bearing


def delay_category(delay_minutes):
    if pd.isna(delay_minutes):
        return "unknown"
    if delay_minutes <= 1:
        return "on_time"
    if delay_minutes <= 5:
        return "moderate"
    return "severe"


def compass_direction(bearing):
    directions = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")
    return directions[int((bearing + 22.5) // 45) % 8]


class FullscreenFrameHeightReset(MacroElement):
    _template = Template(
        """
        {% macro script(this, kwargs) %}
        (function () {
            var map = {{ this._parent.get_name() }};
            var resetMapFrame = function () {
                window.setTimeout(function () {
                    map.invalidateSize();
                    if (window.Streamlit) {
                        window.Streamlit.setFrameHeight({{ this.height }});
                    }
                }, 250);
            };
            map.on("enterFullscreen", resetMapFrame);
            map.on("exitFullscreen", resetMapFrame);
        })();
        {% endmacro %}
        """
    )

    def __init__(self, height):
        super().__init__()
        self.height = height


@st.cache_data(ttl=3600)
def load_stops():
    """Cache active GTFS stops for 1 hour so refreshes are faster."""
    sql = """
    SELECT
        COALESCE(stop_name, 'Stop ' || stop_id) AS label,
        stop_lat::double precision AS latitude,
        stop_lon::double precision AS longitude
    FROM silver.silver_stops
    WHERE is_active
      AND stop_lat IS NOT NULL
      AND stop_lon IS NOT NULL
    """
    return pd.DataFrame(query(sql), columns=["label", "latitude", "longitude"])


st.title("Tartu Bus Map")
st.caption(
    "Pointer = moving | Circle = stopped or unknown direction. "
    "Green: on time (0–1 min) | Yellow: moderate (2–5 min) | "
    "Red: severe (6+ min) | Gray: unknown or stale."
)

with st.sidebar:
    st.subheader("Map controls")
    auto_refresh = st.toggle("Auto-refresh buses (15s)", value=True)
    if st.button("Refresh now", use_container_width=True):
        st.rerun()


@st.fragment(run_every=15 if auto_refresh else None)
def render_map():
    sql = """
    WITH observation_history AS (
        SELECT
            device_id,
            observed_at,
            route_short_name,
            service_date,
            gtfs_trip_id,
            latitude,
            longitude,
            ROW_NUMBER() OVER (
                PARTITION BY device_id
                ORDER BY observed_at DESC, source_poll_id DESC, source_item_index DESC
            ) AS sample_rank
        FROM silver.vehicle_observation
        WHERE is_valid
          AND device_id IS NOT NULL
          AND observed_at >= now() - interval '5 minutes'
          AND latitude IS NOT NULL
          AND longitude IS NOT NULL
    ),
    latest_buses AS (
        SELECT *
        FROM observation_history
        WHERE sample_rank = 1
    ),
    last_stop_delays AS (
        SELECT
            bus.device_id,
            bus.gtfs_trip_id,
            bus.service_date,
            arrival.stop_name,
            arrival.stop_sequence,
            arrival.delay_minutes,
            arrival.actual_arrival
        FROM latest_buses AS bus
        LEFT JOIN LATERAL (
            SELECT
                stop_name,
                stop_sequence,
                delay_minutes,
                actual_arrival
            FROM silver.observed_stop_arrival
            WHERE device_id = bus.device_id
              AND gtfs_trip_id = bus.gtfs_trip_id
              AND service_date = bus.service_date
            ORDER BY actual_arrival DESC, stop_sequence DESC
            LIMIT 1
        ) AS arrival ON TRUE
    )
    SELECT
        'Bus ' || COALESCE(history.route_short_name, 'unknown line') AS label,
        history.latitude,
        history.longitude,
        history.device_id,
        history.observed_at,
        history.route_short_name AS route,
        history.service_date,
        history.gtfs_trip_id,
        history.sample_rank,
        delay.stop_name AS last_stop_name,
        delay.stop_sequence AS last_stop_sequence,
        delay.delay_minutes,
        delay.actual_arrival AS last_arrival_at
    FROM observation_history AS history
    JOIN latest_buses AS latest
      ON latest.device_id = history.device_id
     AND latest.gtfs_trip_id = history.gtfs_trip_id
     AND latest.service_date = history.service_date
    LEFT JOIN last_stop_delays AS delay
      ON delay.device_id = latest.device_id
     AND delay.gtfs_trip_id = latest.gtfs_trip_id
     AND delay.service_date = latest.service_date
    WHERE history.sample_rank <= 4
    """

    try:
        stops = load_stops()
        bus_samples = pd.DataFrame(query(sql), columns=BUS_COLUMNS)
        trip_ids = bus_samples["gtfs_trip_id"].dropna().unique().tolist()
        if trip_ids:
            route_stops_sql = """
            SELECT
                schedule.trip_id AS gtfs_trip_id,
                schedule.stop_sequence,
                COALESCE(schedule.stop_name, 'Stop ' || schedule.stop_id) AS label,
                schedule.route_name
            FROM silver.silver_trip_stop_schedule AS schedule
            JOIN silver.silver_stops AS stops
              ON stops.stop_id = schedule.stop_id
             AND stops.is_active
            WHERE schedule.trip_id = ANY(%s)
            ORDER BY schedule.trip_id, schedule.stop_sequence
            """
            trip_stop_samples = pd.DataFrame(
                query(route_stops_sql, (trip_ids,)),
                columns=["gtfs_trip_id", "stop_sequence", "label", "route_name"],
            )
        else:
            trip_stop_samples = pd.DataFrame(
                columns=["gtfs_trip_id", "stop_sequence", "label", "route_name"]
            )
    except psycopg2.Error:
        st.error(
            "Could not load map data. Check PostgreSQL and confirm that the GTFS "
            "stops, trip-stop schedules, vehicle observations, and observed stop "
            "arrivals are available."
        )
        st.stop()

    latest_buses = (
        bus_samples.sort_values("observed_at", ascending=False)
        .drop_duplicates("device_id")
    )

    now = datetime.now(timezone.utc)
    map_buses = []
    for bus in latest_buses.itertuples(index=False):
        age_seconds = max(0, (now - bus.observed_at.to_pydatetime()).total_seconds())
        if age_seconds > MAX_DISPLAY_AGE_SECONDS:
            continue

        color = DELAY_COLORS["unknown"]
        delay_kind = "unknown"
        last_stop_name = (
            bus.last_stop_name if pd.notna(bus.last_stop_name) else None
        )
        delay_at_last_stop = None
        if (
            pd.notna(bus.delay_minutes)
            and pd.notna(bus.last_arrival_at)
            and 0
            <= (bus.observed_at - bus.last_arrival_at).total_seconds()
            <= DELAY_MAX_AGE_SECONDS
        ):
            delay_kind = delay_category(bus.delay_minutes)
            color = DELAY_COLORS[delay_kind]
            delay_at_last_stop = bus.delay_minutes

        history = bus_samples[
            (bus_samples["device_id"] == bus.device_id)
            & (bus_samples["gtfs_trip_id"] == bus.gtfs_trip_id)
            & (bus_samples["service_date"] == bus.service_date)
        ].sort_values("observed_at")

        status = "Unknown"
        speed_kmh = None
        bearing = None
        route_stops = trip_stop_samples[
            trip_stop_samples["gtfs_trip_id"] == bus.gtfs_trip_id
        ]
        route_name = (
            route_stops["route_name"].dropna().iloc[0]
            if not route_stops.empty and route_stops["route_name"].notna().any()
            else None
        )
        next_stop = None
        if pd.notna(bus.last_stop_sequence):
            route_stops = route_stops[
                route_stops["stop_sequence"] > bus.last_stop_sequence
            ]
            if not route_stops.empty:
                next_stop = route_stops.iloc[0]["label"]

        if age_seconds > FRESH_SECONDS:
            status = "Stale"
            color = DELAY_COLORS["unknown"]
        elif len(history) >= STATUS_MIN_SAMPLES:
            oldest = history.iloc[0]
            newest = history.iloc[-1]
            elapsed_seconds = (
                newest["observed_at"] - oldest["observed_at"]
            ).total_seconds()
            if elapsed_seconds >= STATUS_MIN_SPAN_SECONDS:
                distance, bearing = distance_and_bearing(
                    oldest["latitude"],
                    oldest["longitude"],
                    newest["latitude"],
                    newest["longitude"],
                )
                speed_kmh = distance / elapsed_seconds * 3.6
                if speed_kmh <= STOPPED_SPEED_KMH:
                    status = "Stopped"
                    bearing = None
                elif speed_kmh >= DRIVING_SPEED_KMH:
                    status = "Driving"
                    if distance < 5:
                        bearing = None
                else:
                    status = "Slow / uncertain"
                    if distance < 5:
                        bearing = None

        if status in ("Unknown", "Stale"):
            color = DELAY_COLORS["unknown"]

        map_buses.append(
            {
                "bus": bus,
                "age_seconds": age_seconds,
                "color": color,
                "delay_kind": delay_kind,
                "last_stop_name": last_stop_name,
                "delay_at_last_stop": delay_at_last_stop,
                "status": status,
                "speed_kmh": speed_kmh,
                "bearing": bearing,
                "next_stop": next_stop,
                "route_name": route_name,
            }
        )

    total_count = len(map_buses)
    fresh_count = sum(b["age_seconds"] <= FRESH_SECONDS for b in map_buses)
    on_time_count = sum(b["color"] == DELAY_COLORS["on_time"] for b in map_buses)
    moderate_count = sum(b["color"] == DELAY_COLORS["moderate"] for b in map_buses)
    severe_count = sum(b["color"] == DELAY_COLORS["severe"] for b in map_buses)
    other_count = sum(b["color"] == DELAY_COLORS["unknown"] for b in map_buses)

    metric_values = [
        ("On time (0–1 min)", on_time_count, DELAY_COLORS["on_time"]),
        ("Delayed 2–5 min", moderate_count, DELAY_COLORS["moderate"]),
        ("Delayed 6+ min", severe_count, DELAY_COLORS["severe"]),
        ("Unknown / stale", other_count, DELAY_COLORS["unknown"]),
        ("Total", f"{total_count}", "#000000"),
    ]
    for column, (label, value, color) in zip(st.columns(5), metric_values):
        column.markdown(
            f'<div style="font-size:0.875rem;color:{color};margin-bottom:0.25rem;">'
            f"{escape(label)}</div>"
            f'<div style="font-size:2rem;line-height:1.2;color:{color};">'
            f"{escape(str(value))}</div>",
            unsafe_allow_html=True,
        )

    st.caption(f"Last updated: {datetime.now().strftime('%H:%M:%S')}")

    if fresh_count == 0:
        st.info("No fresh bus locations right now. Stale locations are gray.")
    if stops.empty:
        st.warning("No active GTFS stops are available.")

    map_view = folium.Map(
        location=[58.378, 26.729],
        zoom_start=13,
        tiles=None,
        control_scale=True,
        height=MAP_HEIGHT,
    )

    # Base layers: Street Map & Satellite
    folium.TileLayer(
        tiles="OpenStreetMap",
        name="Street Map",
        show=True,
    ).add_to(map_view)
    folium.TileLayer(
        tiles="https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}",
        attr="Esri",
        name="Satellite",
        show=False,
    ).add_to(map_view)

    # Fullscreen button
    Fullscreen(
        position="topleft",
        title="Expand map",
        title_cancel="Exit fullscreen",
        force_separate_button=True,
    ).add_to(map_view)
    FullscreenFrameHeightReset(MAP_HEIGHT).add_to(map_view)

    stop_layer = folium.FeatureGroup(name="Bus stops", show=True)
    bus_layer = folium.FeatureGroup(name="Buses", show=True)

    for stop in stops.itertuples(index=False):
        folium.CircleMarker(
            location=[stop.latitude, stop.longitude],
            radius=3,
            color="#1769aa",  # blue
            weight=1,
            fill=True,
            fill_color="#42a5f5",  # blue
            fill_opacity=0.9,
            tooltip=escape(stop.label),
        ).add_to(stop_layer)

    bus_table = []
    for item in map_buses:
        bus = item["bus"]
        route_text = bus.route if isinstance(bus.route, str) and bus.route else "?"
        route = escape(route_text)
        bearing = item["bearing"]
        direction_text = "unknown"
        if bearing is not None:
            direction_text = f"{compass_direction(bearing)} ({bearing:.0f} deg)"

        bus_display = (
            f"{bus.label} ({item['route_name']})"
            if item["route_name"]
            else bus.label
        )

        tooltip_parts = [
            escape(bus_display),
            "Delay at last stop: "
            + (
                f"{item['delay_at_last_stop']} min"
                if item["delay_at_last_stop"] is not None
                else "No recent delay"
            ),
            f"Last stop: {escape(str(item['last_stop_name'] or '-'))}",
            "Next stop: " + escape(str(item["next_stop"] or "-")),
            f"Status: {escape(item['status'])}"
            # f"Direction: {escape(direction_text)}",
        ]
        if item["speed_kmh"] is not None:
            tooltip_parts.append(f"Estimated speed: {item['speed_kmh']:.1f} km/h")
        last_update = bus.observed_at.to_pydatetime().astimezone(
            ESTONIA_TIMEZONE
        )
        last_update_text = last_update.strftime("%Y-%m-%d %H:%M:%S")
        tooltip_parts.append(f"Last update: {escape(last_update_text)}")
        tooltip = folium.Tooltip("<br>".join(tooltip_parts), sticky=True)

        text_color = "#111111" if item["color"] == DELAY_COLORS["moderate"] else "#ffffff"
        font_size = 11 if len(route_text) <= 2 else 9

        if bearing is not None:
            # Moving bus: single teardrop pointer rotated by bearing
            icon_html = (
                '<svg width="36" height="36" viewBox="0 0 36 36" '
                'xmlns="http://www.w3.org/2000/svg" '
                'style="filter:drop-shadow(0 1px 2px rgba(0,0,0,0.45));">'
                f'<g transform="rotate({bearing:.1f} 18 18)">'
                '<path d="M18 3 '
                'C24 9, 30 13, 30 20 '
                'A12 12 0 1 1 6 20 '
                'C6 13, 12 9, 18 3 Z" '
                f'fill="{item["color"]}" stroke="#ffffff" stroke-width="2" '
                'stroke-linejoin="round"/>'
                '</g>'
                f'<text x="18" y="20" text-anchor="middle" dominant-baseline="middle" '
                f'font-family="Arial,sans-serif" font-size="{font_size}" '
                f'font-weight="bold" fill="{text_color}">{route}</text>'
                '</svg>'
            )
            folium.Marker(
                location=[bus.latitude, bus.longitude],
                icon=folium.DivIcon(
                    html=icon_html,
                    icon_size=(36, 36),
                    icon_anchor=(18, 18),
                ),
                tooltip=tooltip,
            ).add_to(bus_layer)
        else:
            # Stopped / unknown bearing: clean circle
            icon_html = (
                '<svg width="28" height="28" viewBox="0 0 28 28" '
                'xmlns="http://www.w3.org/2000/svg" '
                'style="filter:drop-shadow(0 1px 2px rgba(0,0,0,0.45));">'
                f'<circle cx="14" cy="14" r="11" fill="{item["color"]}" '
                'stroke="#ffffff" stroke-width="2"/>'
                f'<text x="14" y="15" text-anchor="middle" dominant-baseline="middle" '
                f'font-family="Arial,sans-serif" font-size="{font_size}" '
                f'font-weight="bold" fill="{text_color}">{route}</text>'
                '</svg>'
            )
            folium.Marker(
                location=[bus.latitude, bus.longitude],
                icon=folium.DivIcon(
                    html=icon_html,
                    icon_size=(28, 28),
                    icon_anchor=(14, 14),
                ),
                tooltip=tooltip,
            ).add_to(bus_layer)

        bus_display = (f"{bus.label} ({item['route_name']})"
            if item["route_name"]
            else bus.label
        )
        bus_table.append(
            {   
                "Bus": bus_display,
                "Delay at last stop (min)": item["delay_at_last_stop"],
                "Last stop": item["last_stop_name"] or "-",
                "Next stop": item["next_stop"] or "-",
                "Status": item["status"],
                #"Direction": direction_text,
                #"Estimated speed (km/h)": (round(item["speed_kmh"], 1)
                  # if item["speed_kmh"] is not None
                  # else None),
                "Last update": last_update_text,
            }
        )

    stop_layer.add_to(map_view)
    st_folium(
        map_view,
        key="tartu_live_map",
        height=MAP_HEIGHT,
        use_container_width=True,
        returned_objects=[],
        feature_group_to_add=bus_layer,
        layer_control=folium.LayerControl(collapsed=False),
    )

    st.subheader("Bus status overview")
    if bus_table:
        bus_table_df = pd.DataFrame(bus_table)

        search_query = st.text_input(
            "Search table",
            placeholder="Search bus, status, stop, delay...",
            key="bus_table_search",
            label_visibility="collapsed",
        )
        if search_query:
            mask = bus_table_df.astype(str).apply(
                lambda col: col.str.contains(search_query, case=False, na=False)
            ).any(axis=1)
            bus_table_df = bus_table_df[mask]

        bus_table_df.insert(0, "No.", range(1, len(bus_table_df) + 1))

        gb = GridOptionsBuilder.from_dataframe(bus_table_df)
        gb.configure_default_column(
            wrapHeaderText=True,
            autoHeaderHeight=True,
            filter=False,
            suppressMenu=True,
            suppressHeaderMenuButton=True,
            sortable=True,
            resizable=True,
        )
        gb.configure_column("Next stop", minWidth=140)
        gb.configure_column("Last stop", minWidth=140)
        gb.configure_column("Last update", minWidth=165)
        gb.configure_column(
            "No.",
            width=60,
            pinned="left",
            sortable=False,
            filter=False,
            suppressMenu=True,
            suppressHeaderMenuButton=True,
            valueGetter=JsCode(
                "function(params) { return params.node.rowIndex + 1; }"
            ),
        )
        gb.configure_grid_options(
            onSortChanged=JsCode(
                "function(e) { e.api.refreshCells({ columns: ['No.'], force: true }); }"
            )
        )
        grid_options = gb.build()

        AgGrid(
            bus_table_df,
            gridOptions=grid_options,
            fit_columns_on_grid_load=True,
            theme="streamlit",
            key="bus_status_overview",
            height=320,
            allow_unsafe_jscode=True,
        )
    else:
        st.info("No buses are currently available for the overview.")

render_map()