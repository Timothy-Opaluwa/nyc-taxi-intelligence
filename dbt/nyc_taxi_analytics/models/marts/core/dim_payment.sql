-- NYC Taxi Intelligence
-- Payment method dimension
-- Grain: one row per payment type ID

select *

from unnest([

    struct(
        -1 as payment_type_id,
        'Unmapped or Missing' as payment_method
    ),

    struct(0, 'Flex Fare'),

    struct(1, 'Credit Card'),

    struct(2, 'Cash'),

    struct(3, 'No Charge'),

    struct(4, 'Dispute'),

    struct(5, 'Unknown'),

    struct(6, 'Voided Trip')

])
