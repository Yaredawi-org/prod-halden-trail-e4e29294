import sys
import json
import os
import re
import hashlib
import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


class StateManager:
    def __init__(self, state_path: Optional[str]):
        self.state_path = Path(state_path) if state_path else None
        self.state = {"processed_events": [], "pending_approvals": {}, "completed_actions": {}}
        if self.state_path and self.state_path.exists():
            try:
                with open(self.state_path, 'r') as f:
                    self.state = json.load(f)
            except Exception:
                pass
    
    def save(self):
        if not self.state_path:
            return
        tmp = self.state_path.with_suffix('.tmp')
        with open(tmp, 'w') as f:
            json.dump(self.state, f)
        tmp.replace(self.state_path)
    
    def is_processed(self, event_id: str) -> bool:
        return event_id in self.state.get("processed_events", [])
    
    def mark_processed(self, event_id: str):
        self.state.setdefault("processed_events", []).append(event_id)
        if len(self.state["processed_events"]) > 10000:
            self.state["processed_events"] = self.state["processed_events"][-5000:]
    
    def get_pending(self, approval_id: str) -> Optional[Dict]:
        return self.state.get("pending_approvals", {}).get(approval_id)
    
    def set_pending(self, approval_id: str, data: Dict):
        self.state.setdefault("pending_approvals", {})[approval_id] = data
    
    def pop_pending(self, approval_id: str) -> Optional[Dict]:
        return self.state.get("pending_approvals", {}).pop(approval_id, None)
    
    def is_completed(self, action_key: str) -> bool:
        return action_key in self.state.get("completed_actions", {})
    
    def mark_completed(self, action_key: str, result: Dict):
        self.state.setdefault("completed_actions", {})[action_key] = result


class MoldApp:
    def __init__(self):
        self.mold_path = Path(__file__).resolve().parent / "mold.json"
        self.mold = self.load_mold()
        self.state = StateManager(os.environ.get("RUNTIME_STATE_PATH"))
        self.counter = 0
    
    def load_mold(self) -> Dict:
        with open(self.mold_path, 'r') as f:
            return json.load(f)
    
    def next_id(self, prefix: str) -> str:
        self.counter += 1
        return f"{prefix}-{self.counter}"
    
    def idempotency_key(self, tool: str, *parts: str) -> str:
        raw = tool + "|" + "|".join(parts)
        return hashlib.sha256(raw.encode()).hexdigest()[:32]
    
    def parse_virtual_now(self, virtual_now: str) -> datetime.datetime:
        if not virtual_now:
            virtual_now = self.mold.get("policy_params", {}).get("virtual_now", "2026-12-15T11:00:00Z")
        v = virtual_now.replace('Z', '+00:00')
        return datetime.datetime.fromisoformat(v)
    
    def parse_amount(self, payload: Dict) -> Optional[float]:
        for key in ("amount", "amount_usd"):
            val = payload.get(key)
            if val is not None:
                try:
                    return float(val)
                except (ValueError, TypeError):
                    pass
        msg = str(payload.get("message", ""))
        m = re.search(r"\$\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)", msg)
        if m:
            return float(m.group(1).replace(',', ''))
        return None
    
    def world_call(self, tool: str, args: Dict, idem_key: str) -> Tuple[Optional[Dict], Optional[str]]:
        cid = self.next_id("wc")
        msg = {"id": cid, "method": "world.call", "params": {"tool_name": tool, "arguments": args, "idempotency_key": idem_key}}
        sys.stdout.write(json.dumps(msg) + "\n")
        sys.stdout.flush()
        line = sys.stdin.readline()
        if not line:
            return None, "EOF"
        try:
            resp = json.loads(line)
        except json.JSONDecodeError:
            return None, "invalid JSON"
        if "error" in resp:
            return None, resp["error"]
        return resp.get("result"), None
    
    def handle_health(self, req_id: str) -> Dict:
        return {"id": req_id, "result": {"ok": True, "version": self.mold["version"]}}
    
    def handle_deliver(self, req_id: str, params: Dict) -> Dict:
        kind = params.get("kind", "")
        virtual_now = params.get("virtual_now", "")
        payload = params.get("payload") or {}
        event_id = payload.get("event_id") or self.idempotency_key("event", kind, virtual_now, json.dumps(payload, sort_keys=True))
        
        if self.state.is_processed(event_id):
            return {"id": req_id, "result": {"status": "handled", "summary": f"Duplicate event {event_id} ignored ({self.mold['version']})"}}
        
        try:
            if kind == "ticket.created":
                return self.handle_ticket_created(req_id, event_id, virtual_now, payload)
            elif kind == "refund_requested":
                return self.handle_refund_requested(req_id, event_id, virtual_now, payload)
            elif kind == "approval.decided":
                return self.handle_approval_decided(req_id, event_id, virtual_now, payload)
            elif kind == "schedule.overdue_check":
                return self.handle_overdue_check(req_id, event_id, virtual_now, payload)
            elif kind == "loan_assigned":
                return self.handle_loan_assigned(req_id, event_id, virtual_now, payload)
            elif kind == "loan_returned":
                return self.handle_loan_returned(req_id, event_id, virtual_now, payload)
            else:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Unknown kind {kind} ({self.mold['version']})"}}
        except Exception as e:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Error: {e} ({self.mold['version']})"}}
        finally:
            if not self.state.is_processed(event_id):
                self.state.mark_processed(event_id)
                self.state.save()
    
    def handle_ticket_created(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        msg = str(payload.get("message", "")).lower()
        ticket_id = payload.get("ticket_id", "unknown")
        
        if "refund" in msg:
            return self.handle_refund_requested(req_id, event_id, virtual_now, payload)
        elif "hardware" in msg or "purchase" in msg:
            amount = self.parse_amount(payload)
            if amount is None:
                idem = self.idempotency_key("helpdesk_reply", ticket_id, "ask_amount")
                _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": "Please specify the hardware purchase amount in USD.", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
                if err:
                    return {"id": req_id, "result": {"status": "rejected", "summary": f"Failed to ask for amount: {err} (R2, {self.mold['version']})"}}
                return {"id": req_id, "result": {"status": "deferred", "summary": f"Asked for hardware amount on {ticket_id} (R2, {self.mold['version']})"}}
            
            limit = self.mold["policy_params"].get("hardware_approval_amount_usd", 300)
            if amount > limit:
                idem = self.idempotency_key("teamchat_request_approval", ticket_id, str(amount))
                result, err = self.world_call("teamchat_request_approval", {"channel": self.mold["policy_params"]["approval_channel"], "message": f"Hardware purchase request: ${amount:.2f} for ticket {ticket_id}", "amount_usd": amount}, idem)
                if err or not result or "approval_id" not in result:
                    return {"id": req_id, "result": {"status": "rejected", "summary": f"Approval request failed: {err or 'no approval_id'} (R2, {self.mold['version']})"}}
                
                approval_id = result["approval_id"]
                self.state.set_pending(approval_id, {"type": "hardware_purchase", "ticket_id": ticket_id, "amount": amount, "event_id": event_id})
                self.state.save()
                return {"id": req_id, "result": {"status": "deferred", "summary": f"Hardware purchase ${amount:.2f} pending approval {approval_id} (R2, {self.mold['version']})"}}
            else:
                idem = self.idempotency_key("helpdesk_reply", ticket_id, "auto_approved")
                _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": f"Hardware purchase ${amount:.2f} auto-approved (under ${limit} limit).", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
                if err:
                    return {"id": req_id, "result": {"status": "rejected", "summary": f"Reply failed: {err} (R2, {self.mold['version']})"}}
                return {"id": req_id, "result": {"status": "handled", "summary": f"Hardware purchase ${amount:.2f} auto-approved on {ticket_id} (R2, {self.mold['version']})"}}
        elif "loan" in msg or "equipment" in msg:
            idem = self.idempotency_key("helpdesk_reply", ticket_id, "loan_info")
            _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": "Equipment loans are limited to 14 days. Please specify the asset and user for assignment.", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
            if err:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Reply failed: {err} (R3, {self.mold['version']})"}}
            return {"id": req_id, "result": {"status": "handled", "summary": f"Loan policy info sent for {ticket_id} (R3, {self.mold['version']})"}}
        else:
            return {"id": req_id, "result": {"status": "handled", "summary": f"Ticket {ticket_id} acknowledged ({self.mold['version']})"}}
    
    def handle_refund_requested(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get("ticket_id", "unknown")
        amount = self.parse_amount(payload)
        
        if amount is None:
            idem = self.idempotency_key("helpdesk_reply", ticket_id, "ask_refund_amount")
            _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": "Please specify the refund amount in USD.", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
            if err:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Failed to ask for amount: {err} (R1, {self.mold['version']})"}}
            return {"id": req_id, "result": {"status": "deferred", "summary": f"Asked for refund amount on {ticket_id} (R1, {self.mold['version']})"}}
        
        limit = self.mold["policy_params"].get("approval_limit_usd", 300.0)
        if amount > limit:
            idem = self.idempotency_key("teamchat_request_approval", ticket_id, str(amount))
            result, err = self.world_call("teamchat_request_approval", {"channel": self.mold["policy_params"]["approval_channel"], "message": f"Refund request: ${amount:.2f} for ticket {ticket_id}", "amount_usd": amount}, idem)
            if err or not result or "approval_id" not in result:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Approval request failed: {err or 'no approval_id'} (R1, {self.mold['version']})"}}
            
            approval_id = result["approval_id"]
            self.state.set_pending(approval_id, {"type": "refund", "ticket_id": ticket_id, "amount": amount, "event_id": event_id})
            self.state.save()
            return {"id": req_id, "result": {"status": "deferred", "summary": f"Refund ${amount:.2f} pending approval {approval_id} (R1, {self.mold['version']})"}}
        else:
            idem = self.idempotency_key("helpdesk_reply", ticket_id, "refund_approved")
            _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": f"Refund of ${amount:.2f} approved (under ${limit} limit).", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
            if err:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Reply failed: {err} (R1, {self.mold['version']})"}}
            return {"id": req_id, "result": {"status": "handled", "summary": f"Refund ${amount:.2f} auto-approved on {ticket_id} (R1, {self.mold['version']})"}}
    
    def handle_approval_decided(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        approval_id = payload.get("approval_id") or payload.get("id")
        if not approval_id:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Missing approval_id ({self.mold['version']})"}}
        
        pending = self.state.pop_pending(approval_id)
        if not pending:
            return {"id": req_id, "result": {"status": "handled", "summary": f"Unknown or already processed approval {approval_id} ({self.mold['version']})"}}
        
        approved = payload.get("approved")
        if approved is None:
            decision = str(payload.get("decision", "")).lower()
            approved = decision == "approved"
        
        if not approved:
            ticket_id = pending.get("ticket_id", "unknown")
            idem = self.idempotency_key("helpdesk_reply", ticket_id, "denied")
            _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": f"Your {pending['type']} request was denied.", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
            return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} denied for {pending['type']} (R1/R2, {self.mold['version']})"}}
        
        action_key = f"{pending['type']}_{approval_id}"
        if self.state.is_completed(action_key):
            return {"id": req_id, "result": {"status": "handled", "summary": f"Action {action_key} already completed ({self.mold['version']})"}}
        
        ticket_id = pending.get("ticket_id", "unknown")
        amount = pending.get("amount", 0)
        
        if pending["type"] == "refund":
            idem = self.idempotency_key("helpdesk_reply", ticket_id, "refund_processed")
            _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": f"Refund of ${amount:.2f} has been approved and will be processed.", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
            if err:
                self.state.set_pending(approval_id, pending)
                self.state.save()
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Reply failed: {err} (R1, {self.mold['version']})"}}
        elif pending["type"] == "hardware_purchase":
            idem = self.idempotency_key("helpdesk_reply", ticket_id, "hardware_approved")
            _, err = self.world_call("helpdesk_reply", {"ticket_id": ticket_id, "message": f"Hardware purchase of ${amount:.2f} approved. Provisioning will begin.", "signature": self.mold["policy_params"]["reply_signature"]}, idem)
            if err:
                self.state.set_pending(approval_id, pending)
                self.state.save()
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Reply failed: {err} (R2, {self.mold['version']})"}}
        
        self.state.mark_completed(action_key, {"approved": True, "virtual_now": virtual_now})
        self.state.save()
        return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} granted, {pending['type']} executed (R1/R2, {self.mold['version']})"}}
    
    def handle_overdue_check(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        vnow = self.parse_virtual_now(virtual_now)
        max_days = self.mold["policy_params"].get("loan_max_duration_days", 14)
        
        idem = self.idempotency_key("loans_list_active", "overdue_check", vnow.date().isoformat())
        result, err = self.world_call("loans_list_active", {}, idem)
        if err:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Failed to list loans: {err} (R3, {self.mold['version']})"}}
        
        loans = []
        if result:
            for key in ("loans", "records", "items"):
                if key in result and isinstance(result[key], list):
                    loans = result[key]
                    break
        
        flagged = 0
        for loan in loans:
            assigned_str = loan.get("assigned_at") or loan.get("start_date")
            if not assigned_str:
                continue
            try:
                assigned = datetime.datetime.fromisoformat(assigned_str.replace('Z', '+00:00'))
            except Exception:
                continue
            days = (vnow - assigned).days
            if days > max_days:
                asset = loan.get("asset_id", "unknown")
                user = loan.get("user_id", "unknown")
                loan_id = loan.get("loan_id", "unknown")
                idem2 = self.idempotency_key("teamchat_post", "overdue", loan_id, str(days))
                _, err2 = self.world_call("teamchat_post", {"channel": self.mold["policy_params"]["approval_channel"], "message": f"OVERDUE LOAN: {loan_id} - Asset {asset} assigned to {user} for {days} days (limit {max_days})"}, idem2)
                if not err2:
                    flagged += 1
        
        return {"id": req_id, "result": {"status": "handled", "summary": f"Overdue check complete: {flagged} loans flagged (R3, {self.mold['version']})"}}
    
    def handle_loan_assigned(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        loan_id = payload.get("loan_id", "unknown")
        asset = payload.get("asset_id", "unknown")
        user = payload.get("user_id", "unknown")
        
        idem = self.idempotency_key("helpdesk_note", loan_id, "assigned")
        _, err = self.world_call("helpdesk_note", {"ticket_id": loan_id, "note": f"Loan {loan_id}: Asset {asset} assigned to {user}. Due in {self.mold['policy_params'].get('loan_max_duration_days', 14)} days."}, idem)
        if err:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Note failed: {err} (R3, {self.mold['version']})"}}
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan {loan_id} assignment recorded (R3, {self.mold['version']})"}}
    
    def handle_loan_returned(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        loan_id = payload.get("loan_id", "unknown")
        
        idem = self.idempotency_key("helpdesk_note", loan_id, "returned")
        _, err = self.world_call("helpdesk_note", {"ticket_id": loan_id, "note": f"Loan {loan_id} returned and closed."}, idem)
        if err:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Note failed: {err} (R3, {self.mold['version']})"}}
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan {loan_id} return recorded (R3, {self.mold['version']})"}}
    
    def run(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            req_id = msg.get("id", "unknown")
            method = msg.get("method", "")
            params = msg.get("params") or {}
            
            if method == "health":
                resp = self.handle_health(req_id)
            elif method == "deliver":
                resp = self.handle_deliver(req_id, params)
            else:
                resp = {"id": req_id, "result": {"status": "rejected", "summary": f"Unknown method {method} ({self.mold['version']})"}}
            
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    app = MoldApp()
    app.run()
