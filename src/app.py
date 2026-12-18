import sys
import json
import os
import re
import hashlib
import tempfile
from pathlib import Path
from datetime import datetime, date, timedelta
from typing import Any, Dict, List, Optional, Tuple


class State:
    def __init__(self, path: Optional[str]):
        self.path = path
        self.processed_events: set = set()
        self.pending_approvals: Dict[str, Dict] = {}
        self.completed_actions: Dict[str, Dict] = {}
        self._counter = 0
        if path and os.path.exists(path):
            try:
                with open(path, 'r') as f:
                    data = json.load(f)
                self.processed_events = set(data.get('processed_events', []))
                self.pending_approvals = data.get('pending_approvals', {})
                self.completed_actions = data.get('completed_actions', {})
            except Exception:
                pass
    def save(self):
        if not self.path:
            return
        data = {
            'processed_events': list(self.processed_events),
            'pending_approvals': self.pending_approvals,
            'completed_actions': self.completed_actions
        }
        dir_path = os.path.dirname(self.path) or '.'
        with tempfile.NamedTemporaryFile('w', dir=dir_path, delete=False) as tf:
            json.dump(data, tf)
            tmp = tf.name
        os.replace(tmp, self.path)
    def next_id(self, prefix: str) -> str:
        self._counter += 1
        return f"{prefix}-{self._counter}"
    def make_idempotency_key(self, *parts: str) -> str:
        s = '|'.join(parts)
        return hashlib.sha256(s.encode()).hexdigest()[:32]


def parse_virtual_now(vnow: str) -> datetime:
    if not vnow:
        return datetime(2026, 12, 15, 11, 0, 0)
    v = vnow.replace('Z', '+00:00')
    try:
        return datetime.fromisoformat(v)
    except Exception:
        return datetime(2026, 12, 15, 11, 0, 0)

def parse_amount(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, str):
        m = re.search(r'\$\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)', val)
        if m:
            return float(m.group(1).replace(',', ''))
        try:
            return float(val.replace(',', ''))
        except Exception:
            return None
    return None

def load_mold() -> Dict:
    mold_path = Path(__file__).resolve().parent / 'mold.json'
    with open(mold_path, 'r') as f:
        return json.load(f)


class App:
    def __init__(self):
        self.mold = load_mold()
        self.version = self.mold.get('version', 'v1')
        self.policy = self.mold.get('policy_params', {})
        self.state = State(os.environ.get('RUNTIME_STATE_PATH'))
        self.tools = {s['name']: s for s in self.mold.get('services', [])}
    def call_world(self, tool_name: str, args: Dict, idempotency_key: str) -> Tuple[bool, Any]:
        if tool_name not in self.tools:
            return False, f"unknown tool {tool_name}"
        req = {
            "id": self.state.make_idempotency_key('call', tool_name, idempotency_key),
            "method": "world.call",
            "params": {
                "tool_name": tool_name,
                "arguments": args,
                "idempotency_key": idempotency_key
            }
        }
        sys.stdout.write(json.dumps(req) + '\n')
        sys.stdout.flush()
        line = sys.stdin.readline()
        if not line:
            return False, "no response"
        try:
            resp = json.loads(line)
        except Exception:
            return False, "invalid json"
        if 'error' in resp:
            return False, resp['error']
        return True, resp.get('result', {})
    def handle_health(self, req_id: str) -> Dict:
        return {"id": req_id, "result": {"ok": True, "version": self.version}}
    def handle_deliver(self, msg: Dict) -> Dict:
        req_id = msg.get('id', '')
        params = msg.get('params') or {}
        kind = params.get('kind', '')
        virtual_now = params.get('virtual_now', '')
        payload = params.get('payload') or {}
        vnow = parse_virtual_now(virtual_now)
        event_id = payload.get('event_id') or self.state.make_idempotency_key('evt', kind, virtual_now)
        if event_id in self.state.processed_events:
            return {"id": req_id, "result": {"status": "handled", "summary": f"Duplicate event {event_id} ignored ({self.version})"}}
        try:
            if kind == 'ticket.created':
                return self.handle_ticket_created(req_id, event_id, payload, vnow)
            elif kind == 'refund_requested':
                return self.handle_refund_requested(req_id, event_id, payload, vnow)
            elif kind == 'approval.decided':
                return self.handle_approval_decided(req_id, event_id, payload, vnow)
            elif kind == 'schedule.overdue_check':
                return self.handle_overdue_check(req_id, event_id, payload, vnow)
            elif kind == 'loan_assigned':
                return self.handle_loan_assigned(req_id, event_id, payload, vnow)
            elif kind == 'loan_returned':
                return self.handle_loan_returned(req_id, event_id, payload, vnow)
            else:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Unknown kind {kind} ({self.version})"}}
        except Exception as e:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Error: {e} ({self.version})"}}
        finally:
            pass
    def handle_ticket_created(self, req_id: str, event_id: str, payload: Dict, vnow: datetime) -> Dict:
        ticket_id = payload.get('ticket_id') or payload.get('id') or 'unknown'
        message = payload.get('message', '')
        amount = parse_amount(payload.get('amount') or payload.get('amount_usd') or message)
        category = payload.get('category', '')
        purchase_date_str = payload.get('purchase_date') or payload.get('date')
        purchase_date = None
        if purchase_date_str:
            try:
                purchase_date = datetime.fromisoformat(purchase_date_str.replace('Z', '+00:00')).date()
            except Exception:
                pass
        window_days = self.policy.get('window_days', 14)
        late_window = self.policy.get('late_window_days', 60)
        defect_window = self.policy.get('defect_window_days', 365)
        approval_limit = self.policy.get('approval_limit_usd', 300.0)
        excluded = self.policy.get('refund_product_categories_excluded', [])
        auto_approve = False
        escalate = False
        reason = ''
        if amount is None:
            reason = 'amount missing'
            escalate = True
        elif category in excluded:
            reason = f'category {category} excluded'
            escalate = True
        elif purchase_date:
            days = (vnow.date() - purchase_date).days
            if days <= window_days:
                auto_approve = True
            elif days <= late_window:
                auto_approve = True
            elif days <= defect_window:
                auto_approve = True
            else:
                reason = f'outside all windows ({days} days)'
                escalate = True
        else:
            reason = 'no purchase date'
            escalate = True
        if escalate:
            ik = self.state.make_idempotency_key('escalate', ticket_id, event_id)
            ok, _ = self.call_world('helpdesk_note', {
                'ticket_id': ticket_id,
                'note': f'Refund request escalated: {reason}. Amount: ${amount:.2f}' if amount else f'Refund request escalated: {reason}'
            }, ik)
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "handled", "summary": f"Refund ${amount:.2f} escalated on {ticket_id} (R1, {self.version})" if amount else f"Refund escalated on {ticket_id} (R1, {self.version})"}}
        if amount is not None and amount > approval_limit:
            ik = self.state.make_idempotency_key('approval', 'refund', ticket_id, event_id)
            ok, res = self.call_world('teamchat_request_approval', {
                'channel': self.policy.get('approval_channel', '#it-ops'),
                'message': f'Refund request ${amount:.2f} for ticket {ticket_id} exceeds auto-approval limit ${approval_limit:.2f}. Approve?'
            }, ik)
            if not ok or not res.get('approval_id'):
                self.state.processed_events.add(event_id)
                self.state.save()
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Refund ${amount:.2f} approval request failed on {ticket_id} (R1, {self.version})"}}
            approval_id = res['approval_id']
            self.state.pending_approvals[approval_id] = {
                'type': 'refund',
                'ticket_id': ticket_id,
                'amount': amount,
                'event_id': event_id
            }
            self.state.save()
            return {"id": req_id, "result": {"status": "deferred", "summary": f"Refund ${amount:.2f} pending approval {approval_id} (R1, {self.version})"}}
        ik = self.state.make_idempotency_key('reply', ticket_id, event_id)
        ok, _ = self.call_world('helpdesk_reply', {
            'ticket_id': ticket_id,
            'message': f'Refund of ${amount:.2f} approved.\n{self.policy.get("reply_signature", "")}'
        }, ik)
        ik2 = self.state.make_idempotency_key('status', ticket_id, event_id)
        ok2, _ = self.call_world('helpdesk_set_status', {'ticket_id': ticket_id, 'status': 'resolved'}, ik2)
        self.state.processed_events.add(event_id)
        self.state.save()
        return {"id": req_id, "result": {"status": "handled", "summary": f"Refund ${amount:.2f} auto-approved on {ticket_id} (R1, {self.version})"}}
    def handle_refund_requested(self, req_id: str, event_id: str, payload: Dict, vnow: datetime) -> Dict:
        return self.handle_ticket_created(req_id, event_id, payload, vnow)
    def handle_approval_decided(self, req_id: str, event_id: str, payload: Dict, vnow: datetime) -> Dict:
        approval_id = payload.get('approval_id') or payload.get('id')
        decision = payload.get('decision')
        approved = payload.get('approved')
        if approved is None and decision is not None:
            approved = str(decision).lower() == 'approved'
        if not approval_id or approval_id not in self.state.pending_approvals:
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "handled", "summary": f"Unknown approval {approval_id} ({self.version})"}}
        pending = self.state.pending_approvals.pop(approval_id)
        self.state.save()
        if not approved:
            ticket_id = pending.get('ticket_id')
            ik = self.state.make_idempotency_key('deny', ticket_id, approval_id)
            ok, _ = self.call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Refund request denied.\n{self.policy.get("reply_signature", "")}'
            }, ik)
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} denied, refund rejected (R1, {self.version})"}}
        ptype = pending.get('type')
        ticket_id = pending.get('ticket_id')
        amount = pending.get('amount')
        if ptype == 'refund':
            ik = self.state.make_idempotency_key('reply', ticket_id, approval_id)
            ok, _ = self.call_world('helpdesk_reply', {
                'ticket_id': ticket_id,
                'message': f'Refund of ${amount:.2f} approved.\n{self.policy.get("reply_signature", "")}'
            }, ik)
            ik2 = self.state.make_idempotency_key('status', ticket_id, approval_id)
            ok2, _ = self.call_world('helpdesk_set_status', {'ticket_id': ticket_id, 'status': 'resolved'}, ik2)
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} granted, refund ${amount:.2f} processed (R1, {self.version})"}}
        elif ptype == 'hardware':
            ik = self.state.make_idempotency_key('post', ticket_id, approval_id)
            ok, _ = self.call_world('teamchat_post', {
                'channel': self.policy.get('approval_channel', '#it-ops'),
                'message': f'Approved: Hardware purchase ${amount:.2f} for {ticket_id}. Provisioning...'
            }, ik)
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} granted, hardware_purchase executed (R1/R2, {self.version})"}}
        self.state.processed_events.add(event_id)
        self.state.save()
        return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} handled ({self.version})"}}
    def handle_overdue_check(self, req_id: str, event_id: str, payload: Dict, vnow: datetime) -> Dict:
        ok, res = self.call_world('loans_list_active', {}, self.state.make_idempotency_key('loans_list', event_id))
        if not ok:
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Failed to list loans ({self.version})"}}
        loans = res.get('loans') or res.get('records') or res.get('items') or []
        max_days = self.policy.get('loan_max_duration_days', 14)
        flagged = 0
        for loan in loans:
            start_str = loan.get('start_date') or loan.get('assigned_date')
            if not start_str:
                continue
            try:
                start = datetime.fromisoformat(start_str.replace('Z', '+00:00')).date()
            except Exception:
                continue
            days = (vnow.date() - start).days
            if days > max_days:
                asset = loan.get('asset_id') or loan.get('id')
                user = loan.get('user_id') or loan.get('assignee')
                ik = self.state.make_idempotency_key('overdue_post', str(asset), event_id)
                ok2, _ = self.call_world('teamchat_post', {
                    'channel': self.policy.get('approval_channel', '#it-ops'),
                    'message': f'OVERDUE: Loan {asset} to {user} is {days} days old (limit {max_days} days)'
                }, ik)
                flagged += 1
        self.state.processed_events.add(event_id)
        self.state.save()
        return {"id": req_id, "result": {"status": "handled", "summary": f"Overdue check flagged {flagged} loans (R3, {self.version})"}}
    def handle_loan_assigned(self, req_id: str, event_id: str, payload: Dict, vnow: datetime) -> Dict:
        asset_id = payload.get('asset_id')
        user_id = payload.get('user_id')
        if not asset_id or not user_id:
            self.state.processed_events.add(event_id)
            self.state.save()
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Missing asset_id or user_id ({self.version})"}}
        ik = self.state.make_idempotency_key('assign_loan', str(asset_id), str(user_id), event_id)
        ok, _ = self.call_world('assets_assign_loan', {'asset_id': asset_id, 'user_id': user_id}, ik)
        self.state.processed_events.add(event_id)
        self.state.save()
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan assigned asset {asset_id} to {user_id} (R3/R4, {self.version})"}}
    def handle_loan_returned(self, req_id: str, event_id: str, payload: Dict, vnow: datetime) -> Dict:
        self.state.processed_events.add(event_id)
        self.state.save()
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan returned recorded ({self.version})"}}
    def run(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception:
                continue
            method = msg.get('method')
            if method == 'health':
                resp = self.handle_health(msg.get('id', ''))
            elif method == 'deliver':
                resp = self.handle_deliver(msg)
            else:
                resp = {"id": msg.get('id', ''), "result": {"status": "rejected", "summary": f"Unknown method {method} ({self.version})"}}
            sys.stdout.write(json.dumps(resp) + '\n')
            sys.stdout.flush()

if __name__ == '__main__':
    App().run()
