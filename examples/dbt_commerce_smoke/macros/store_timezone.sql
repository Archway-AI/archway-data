{# The bundled Rust engine has no ICU extension. Resolve the IANA zone once
   during dbt compilation and export plain UTC intervals with the model. #}
{% macro shopify_offsets(zone) %}
    {% set zone = zone | replace("'", "''") %}
    {% set transitions %}
        with days as (
            select t, epoch(timezone('{{ zone }}', t)) - epoch(t) as shift
            from generate_series(timestamptz '1970-01-01 00:00:00+00',
                                 timestamptz '2101-01-01 00:00:00+00', interval 24 hour) d(t)
        ), changed as (
            select t from days qualify shift <> lag(shift) over (order by t)
        ), samples as (
            select timestamptz '1970-01-01 00:00:00+00' as at_utc
            union all
            select at_utc from changed,
                generate_series(t - interval 24 hour, t, interval 1 minute) m(at_utc)
        ), offsets as (
            select epoch(at_utc)::bigint as start_at,
                   (epoch(timezone('{{ zone }}', at_utc)) - epoch(at_utc))::bigint as seconds_east
            from samples
            qualify seconds_east is distinct from lag(seconds_east) over (order by at_utc)
        )
        select start_at, lead(start_at, 1, 4133980800) over (order by start_at), seconds_east
        from offsets order by start_at
    {% endset %}
    {% if execute %}
        {% set rows = run_query(transitions).rows %}
        left join (values
        {% for start, stop, offset in rows %}
            ({{ start }}, {{ stop }}, {{ offset }}){{ ',' if not loop.last }}
        {% endfor %}
        ) as tz(start_at, stop_at, seconds_east)
        on epoch_ms(event_at) >= tz.start_at * 1000::bigint
       and epoch_ms(event_at) < tz.stop_at * 1000::bigint
    {% endif %}
{% endmacro %}
