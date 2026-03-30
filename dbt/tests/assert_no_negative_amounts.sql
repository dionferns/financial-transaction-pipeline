/*
  assert_no_negative_amounts
  --------------------------
  Singular test: verifies that the fct_transactions table contains no rows
  with a negative or zero amount. Any rows returned cause the test to fail.
  This complements the generic not_null test by enforcing a business rule that
  cannot be expressed as a standard schema test.
*/

select
    transaction_id,
    amount,
    transaction_type,
    status
from {{ ref('fct_transactions') }}
where amount <= 0
