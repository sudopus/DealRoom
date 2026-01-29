"""
HubspotOpusBridge - Azure Function
Receives HubSpot deal property change webhooks and triggers Opus jobs.
"""

import json
import logging
import os
from typing import Optional

import azure.functions as func
import requests

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------

def get_config() -> dict:
    return {
        "opus_service_key": os.environ.get("OPUS_SERVICE_KEY", ""),
        "opus_workflow_id": os.environ.get("OPUS_WORKFLOW_ID", ""),
        "trigger_deal_stage": os.environ.get("TRIGGER_DEAL_STAGE", ""),
        "hubspot_token": os.environ.get("HUBSPOT_PRIVATE_APP_TOKEN", ""),
        "hubspot_base_url": os.environ.get("HUBSPOT_BASE_URL", "https://api.hubapi.com"),
    }

# -----------------------------------------------------------------------------
# HubSpot CRM API Helpers
# -----------------------------------------------------------------------------

def hubspot_headers(token: str) -> dict:
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }


def fetch_deal(base_url: str, token: str, deal_id: int) -> dict:
    """Fetch deal with associations to contacts and companies."""
    url = (
        f"{base_url}/crm/v3/objects/deals/{deal_id}"
        "?associations=contacts,companies"
        "&properties=dealname,hubspot_owner_id,dealstage"
    )
    resp = requests.get(url, headers=hubspot_headers(token), timeout=30)
    resp.raise_for_status()
    return resp.json()


def fetch_contacts_batch(base_url: str, token: str, contact_ids: list[int]) -> list[dict]:
    """Batch read contacts by IDs."""
    if not contact_ids:
        return []
    url = f"{base_url}/crm/v3/objects/contacts/batch/read"
    payload = {
        "properties": ["firstname", "lastname", "email"],
        "inputs": [{"id": str(cid)} for cid in contact_ids],
    }
    resp = requests.post(url, headers=hubspot_headers(token), json=payload, timeout=30)
    resp.raise_for_status()
    return resp.json().get("results", [])


def fetch_owner(base_url: str, token: str, owner_id: str) -> Optional[dict]:
    """Fetch owner details by owner ID."""
    if not owner_id:
        return None
    url = f"{base_url}/crm/v3/owners/{owner_id}"
    resp = requests.get(url, headers=hubspot_headers(token), timeout=30)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.json()


def fetch_company(base_url: str, token: str, company_id: int) -> Optional[dict]:
    """Fetch company by ID."""
    url = f"{base_url}/crm/v3/objects/companies/{company_id}?properties=name"
    resp = requests.get(url, headers=hubspot_headers(token), timeout=30)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.json()


def extract_associated_ids(deal_data: dict, association_type: str) -> list[int]:
    """Extract associated object IDs from deal associations."""
    associations = deal_data.get("associations", {})
    type_data = associations.get(association_type, {})
    results = type_data.get("results", [])
    return [int(r["id"]) for r in results if r.get("id")]


def collect_stakeholder_emails(
    base_url: str,
    token: str,
    contact_ids: list[int],
    owner_id: Optional[str],
) -> list[str]:
    """Collect deduplicated stakeholder emails from contacts and owner."""
    emails = set()

    # Fetch contact emails
    if contact_ids:
        contacts = fetch_contacts_batch(base_url, token, contact_ids)
        for contact in contacts:
            email = contact.get("properties", {}).get("email")
            if email:
                emails.add(email.lower().strip())

    # Fetch owner email
    if owner_id:
        owner = fetch_owner(base_url, token, owner_id)
        if owner:
            owner_email = owner.get("email")
            if owner_email:
                emails.add(owner_email.lower().strip())

    return list(emails)


def build_slack_channel_name(deal_id: int, company_name: Optional[str]) -> str:
    """Construct Slack channel name from company and deal ID."""
    if company_name:
        safe_name = company_name.lower().replace(" ", "-")
        # Remove non-alphanumeric chars except hyphens
        safe_name = "".join(c for c in safe_name if c.isalnum() or c == "-")
        # Slack channel names max 80 chars, keep it reasonable
        safe_name = safe_name[:50]
        return f"deal-{safe_name}-{deal_id}"
    return f"deal-{deal_id}"


# -----------------------------------------------------------------------------
# Opus Jobs Operator API Helpers
# -----------------------------------------------------------------------------

OPUS_BASE_URL = "https://operator.opus.com"


def opus_headers(service_key: str) -> dict:
    return {
        "Content-Type": "application/json",
        "x-service-key": service_key,
    }


def initiate_opus_job(service_key: str, workflow_id: str, title: str, description: str) -> str:
    """Initiate an Opus job and return the jobExecutionId."""
    url = f"{OPUS_BASE_URL}/job/initiate"
    payload = {
        "workflowId": workflow_id,
        "title": title,
        "description": description,
    }
    resp = requests.post(url, headers=opus_headers(service_key), json=payload, timeout=30)
    resp.raise_for_status()
    return resp.json()["jobExecutionId"]


def execute_opus_job(service_key: str, job_execution_id: str, payload_schema: dict) -> dict:
    """Execute an Opus job with the given payload schema."""
    url = f"{OPUS_BASE_URL}/job/execute"
    payload = {
        "jobExecutionId": job_execution_id,
        "jobPayloadSchemaInstance": payload_schema,
    }
    resp = requests.post(url, headers=opus_headers(service_key), json=payload, timeout=30)
    resp.raise_for_status()
    return resp.json()


def build_opus_payload(
    object_id: int,
    portal_id: int,
    subscription_type: str,
    property_name: str,
    property_value: str,
    occurred_at: int,
    stakeholder_emails: list[str],
    slack_channel_name: str,
) -> dict:
    """Build the jobPayloadSchemaInstance for Opus."""
    return {
        "hubspot_object_id": {"value": object_id, "type": "int"},
        "hubspot_portal_id": {"value": portal_id, "type": "int"},
        "hubspot_subscription_type": {"value": subscription_type, "type": "str"},
        "hubspot_property_name": {"value": property_name, "type": "str"},
        "hubspot_property_value": {"value": property_value, "type": "str"},
        "hubspot_occurred_at": {"value": occurred_at, "type": "int"},
        "stakeholder_emails": {"value": json.dumps(stakeholder_emails), "type": "str"},
        "slack_channel_name": {"value": slack_channel_name, "type": "str"},
    }


# -----------------------------------------------------------------------------
# Response Helpers
# -----------------------------------------------------------------------------

def json_response(body: dict, status_code: int) -> func.HttpResponse:
    return func.HttpResponse(
        body=json.dumps(body),
        status_code=status_code,
        mimetype="application/json",
    )


# -----------------------------------------------------------------------------
# Main Function
# -----------------------------------------------------------------------------

def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("HubspotOpusBridge: Received webhook request")

    # Parse request body
    try:
        body = req.get_json()
    except ValueError:
        logging.error("Invalid JSON body")
        return json_response({"error": "Invalid JSON body"}, 400)

    # Extract fields
    subscription_type = body.get("subscriptionType")
    property_name = body.get("propertyName")
    property_value = body.get("propertyValue")
    object_id = body.get("objectId")
    portal_id = body.get("portalId")
    occurred_at = body.get("occurredAt")

    # Validate required fields
    if not all([subscription_type, property_name, object_id, portal_id]):
        logging.warning("Missing required fields in webhook payload")
        return json_response({"error": "Missing required fields"}, 400)

    # Load configuration
    config = get_config()
    trigger_stage = config["trigger_deal_stage"]

    # Check if this is a target event
    if subscription_type != "deal.propertyChange":
        logging.info(f"Ignoring event: subscriptionType={subscription_type}")
        return json_response({
            "message": "Ignored event, not a deal property change",
            "subscriptionType": subscription_type,
        }, 200)

    if property_name != "dealstage":
        logging.info(f"Ignoring event: propertyName={property_name}")
        return json_response({
            "message": "Ignored event, not a dealstage change",
            "propertyName": property_name,
        }, 200)

    if property_value != trigger_stage:
        logging.info(f"Ignoring event: propertyValue={property_value}, expected={trigger_stage}")
        return json_response({
            "message": "Ignored event, not target stage",
            "propertyValue": property_value,
            "expectedStage": trigger_stage,
        }, 200)

    logging.info(f"Processing dealstage change: dealId={object_id}, stage={property_value}")

    # Enrich from HubSpot CRM
    base_url = config["hubspot_base_url"]
    token = config["hubspot_token"]

    try:
        # Fetch deal
        deal_data = fetch_deal(base_url, token, object_id)
        deal_props = deal_data.get("properties", {})
        deal_name = deal_props.get("dealname", "")
        owner_id = deal_props.get("hubspot_owner_id")

        # Extract associated contact and company IDs
        contact_ids = extract_associated_ids(deal_data, "contacts")
        company_ids = extract_associated_ids(deal_data, "companies")

        # Collect stakeholder emails
        stakeholder_emails = collect_stakeholder_emails(base_url, token, contact_ids, owner_id)
        logging.info(f"Collected {len(stakeholder_emails)} stakeholder emails")

        # Get company name for channel naming
        company_name = None
        if company_ids:
            company = fetch_company(base_url, token, company_ids[0])
            if company:
                company_name = company.get("properties", {}).get("name")

        # Build Slack channel name
        slack_channel_name = build_slack_channel_name(object_id, company_name)
        logging.info(f"Slack channel name: {slack_channel_name}")

    except requests.RequestException as e:
        logging.error(f"HubSpot CRM API error: {e}")
        return json_response({
            "error": "HubSpot CRM API error",
            "details": str(e),
        }, 502)

    # Call Opus Jobs Operator
    try:
        opus_key = config["opus_service_key"]
        workflow_id = config["opus_workflow_id"]

        # Step 1: Initiate job
        job_title = f"HubSpot Deal {object_id}"
        job_description = f"Triggered from HubSpot dealstage change to {property_value}"
        job_execution_id = initiate_opus_job(opus_key, workflow_id, job_title, job_description)
        logging.info(f"Opus job initiated: jobExecutionId={job_execution_id}")

        # Step 2: Execute job
        opus_payload = build_opus_payload(
            object_id=object_id,
            portal_id=portal_id,
            subscription_type=subscription_type,
            property_name=property_name,
            property_value=property_value,
            occurred_at=occurred_at or 0,
            stakeholder_emails=stakeholder_emails,
            slack_channel_name=slack_channel_name,
        )
        execute_opus_job(opus_key, job_execution_id, opus_payload)
        logging.info(f"Opus job executed: jobExecutionId={job_execution_id}")

    except requests.RequestException as e:
        logging.error(f"Opus API error: {e}")
        return json_response({
            "error": "Opus API error",
            "details": str(e),
        }, 502)

    # Success
    return json_response({
        "message": "Opus job started",
        "jobExecutionId": job_execution_id,
        "stakeholderEmails": stakeholder_emails,
        "slackChannelName": slack_channel_name,
    }, 201)
