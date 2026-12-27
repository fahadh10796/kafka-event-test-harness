*** Settings ***
Documentation     End-to-end event flow tests.
...               Publish -> consume -> schema-validate -> store ->
...               assert in DB -> enquiry API check, plus a bad event
...               routed to the error store.
...               Runs in in-memory mode by default (no broker needed).
Library           ${CURDIR}/../../harness/robot_keywords.py
Suite Setup       Start Event Pipeline
Suite Teardown    Stop Event Pipeline


*** Test Cases ***
Valid Event Is Stored And Visible Via Enquiry
    ${event_id}=    Publish Valid Event    customer_id=cust-1001
    ...    event_type=balance_adjustment    amount=250.00    currency=INR
    Event Should Be Stored    ${event_id}
    Enquiry Should Return Event    ${event_id}

Payment Event For Another Customer Is Stored
    ${event_id}=    Publish Valid Event    customer_id=cust-2002
    ...    event_type=payment_received    amount=999.50    currency=USD
    Event Should Be Stored    ${event_id}    timeout=5
    Enquiry Should Return Event    ${event_id}

Invalid Event Goes To Error Store
    ${event_id}=    Publish Invalid Event    customer_id=cust-3003
    Bad Event Should Be In Error Store    ${event_id}
