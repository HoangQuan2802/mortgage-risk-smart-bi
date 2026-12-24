-- One row per state that has loans, with its full name for user questions.
select
    states.property_state as state_code,
    coalesce(names.state_name, states.property_state) as state_name
from (
    select distinct property_state
    from {{ ref('stg_loans') }}
    where property_state is not null
) as states
left join {{ ref('state_names') }} as names
    on names.state_code = states.property_state