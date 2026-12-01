"""Runs on a cluster login node; bounded, read-only Slurm queries."""
import datetime
import getpass
import json
import re
import subprocess
import sys
import socket
import os
import signal
import shutil
import csv
import io
from decimal import Decimal


def run(args, timeout=18):
    # Site utilities such as hyakalloc spawn Slurm clients; bound the entire owned tree.
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         universal_newlines=True, start_new_session=True)
    try:
        out, err = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        p.communicate()
        raise RuntimeError('%s timed out after %s seconds' % (' '.join(args[:2]), timeout))
    if p.returncode:
        raise RuntimeError(err.strip() or 'Command failed: ' + args[0])
    return out


def fields(line):
    return dict(re.findall(r'(?:^|\s)(\w+)=(\S*)', line))


def tres(value, key):
    for item in value.split(','):
        k, _, v = item.partition('=')
        if k == key:
            try:
                return int(v)
            except ValueError:
                return 0
    return 0


def parse_allocations(output):
    """Parse hyakalloc's account/partition TOTAL, USED and FREE rows."""
    allocations = []
    current = None
    for line in output.splitlines():
        if '│' not in line:
            continue
        cells = [cell.strip() for cell in line.split('│')[1:-1]]
        if len(cells) != 6 or cells[5] not in ('TOTAL', 'USED', 'FREE'):
            continue
        account, partition, cpus, memory, gpus, kind = cells
        if kind == 'TOTAL':
            current = dict(account=account, partition=partition)
            allocations.append(current)
        if current is not None:
            current[kind.lower()] = dict(cpus=int(cpus), memory=memory, gpus=int(gpus))
    return [a for a in allocations if all(k in a for k in ('total','used','free'))]


def parse_group_jobs(records, account_names, nodes):
    """Use allocated TRES, never pending requests or per-node request counts."""
    allowed = set(account_names)
    node_by_name = {n['name']: n for n in nodes}
    jobs = []
    for record in records:
        account = record.get('account', '')
        states = record.get('job_state') or []
        if isinstance(states, str):
            states = [states]
        state = next((s for s in states if s in ('RUNNING', 'COMPLETING', 'SUSPENDED')), None)
        if account not in allowed or not state:
            continue
        allocated = record.get('tres_alloc_str') or ''
        types = {}
        for entry in allocated.split(','):
            key, _, value = entry.partition('=')
            if key.startswith('gres/gpu:') and value.isdigit():
                model = key[len('gres/gpu:'):].upper()
                types[model] = types.get(model, 0) + int(value)
        total = tres(allocated, 'gres/gpu') or sum(types.values())
        if not total:
            continue
        if not types:
            for detail in record.get('gres_detail') or []:
                for model, count in re.findall(r'gpu:([^:(),]+):(\d+)', detail):
                    types[model.upper()] = types.get(model.upper(), 0) + int(count)
        nodelist = record.get('nodes') or ''
        if not types and nodelist in node_by_name:
            match = re.search(r'gpu:([^:(),]+):\d+', node_by_name[nodelist].get('gres', ''))
            if match:
                types[match.group(1).upper()] = total
        if sum(types.values()) != total:
            types = {'UNKNOWN': total}
        jobs.append(dict(id=str(record.get('job_id', '')), user=record.get('user_name') or 'Unknown',
                         name=record.get('name') or '', state=state, account=account,
                         partition=record.get('partition') or '', nodelist=nodelist,
                         gpus=total, gpu_types=types,
                         scope='checkpoint' if account.startswith('ckpt-') else 'account'))
    return jobs


def parse_group_queue(output):
    keys = ['job_id', 'user_name', 'name', 'job_state', 'account', 'partition', 'nodes', 'tres_alloc_str']
    records = []
    for line in output.splitlines():
        if not line.strip():
            continue
        cells = line.split(chr(31))
        if cells[-1] == '':
            cells.pop()
        if len(cells) != len(keys):
            raise ValueError('Unexpected GPU activity response format')
        records.append(dict(zip(keys, (cell.strip() for cell in cells))))
    return records


def group_accounts(accounts, group):
    """The group's Slurm accounts: GROUP itself plus site variants like gpu-a40-GROUP or ckpt-GROUP."""
    return sorted(set(a[0] for a in accounts if a[0] == group or a[0].endswith('-' + group)))


def group_activity(accounts, nodes, group, account_error=None):
    if not group:
        return dict(jobs=[], error=None, disabled=True)
    if account_error:
        return dict(jobs=[], error='Account associations could not be refreshed: ' + account_error)
    names = group_accounts(accounts, group)
    if not names:
        return dict(jobs=[], error=None)
    try:
        # Exact association names need no group-name expansion from the site's wrapper.
        executable = '/usr/bin/squeue' if os.path.isfile('/usr/bin/squeue') else 'squeue'
        columns = ['JobID', 'UserName', 'Name', 'State', 'Account', 'Partition', 'NodeList', 'tres-alloc']
        output_format = ','.join(column + ':0' + chr(31) for column in columns)
        output = run([executable, '--accounts=' + ','.join(names),
                      '--states=RUNNING,COMPLETING,SUSPENDED', '--noheader', '--Format=' + output_format], 25)
        return dict(jobs=parse_group_jobs(parse_group_queue(output), names, nodes), error=None)
    except Exception as e:
        return dict(jobs=[], error=str(e))


def snapshot(group=''):
    user = getpass.getuser()
    jobs = []
    for line in run(['squeue', '-u', user, '-h', '-o', '%i|%j|%T|%P|%D|%C|%b|%M|%l|%R|%a|%N']).splitlines():
        row = line.split('|')
        if len(row) != 12:
            continue
        job = dict(zip(['id','name','state','partition','nodes','cpus','gres','elapsed','limit','reason','account','nodelist'], row))
        job['nodes'] = int(job['nodes'])
        job['cpus'] = int(job['cpus'])
        job['gpus'] = sum(int(x) for x in re.findall(r'(?:^|,)gres/gpu(?::[^:,]+)?:(\d+)', job['gres']))
        jobs.append(job)
    nodes = []
    for line in run(['scontrol', 'show', 'nodes', '-o']).splitlines():
        n = fields(line)
        if 'NodeName' not in n:
            continue
        state = n.get('State', 'UNKNOWN')
        usable = not any(x in state for x in ['DOWN','DRAIN','FAIL','MAINT','UNKNOWN','NOT_RESPONDING','POWERED_DOWN','POWERING_DOWN','INVALID'])
        total_gpu = tres(n.get('CfgTRES',''), 'gres/gpu')
        used_gpu = tres(n.get('AllocTRES',''), 'gres/gpu')
        nodes.append(dict(name=n['NodeName'], partitions=n.get('Partitions','').split(','), state=state,
                          cpus=int(n.get('CPUEfctv', n.get('CPUTot',0))), allocated_cpus=int(n.get('CPUAlloc',0)),
                          gpus=total_gpu, allocated_gpus=used_gpu, schedulable=usable,
                          gres=n.get('Gres',''), memory_mb=int(n.get('RealMemory',0))))
    warnings = []
    account_error = None
    try:
        accounts = [x.split('|')[:3] for x in run(['sacctmgr','-n','-P','show','assoc','where','user='+user,'format=Account,Partition,QOS']).splitlines() if x.strip()]
    except Exception as e:
        accounts = []
        account_error = str(e)
        warnings.append(str(e))
    allocations = []
    allocation_error = None
    checkpoint = None
    allocations_supported = shutil.which('hyakalloc') is not None
    try:
        allocations = parse_allocations(run(['hyakalloc', '-u', user], 25)) if allocations_supported else []
        if allocations_supported and not allocations:
            allocation_error = 'No account allocation rows returned by hyakalloc.'
    except Exception as e:
        allocation_error = str(e)
    try:
        recent = [dict(zip(['id','name','state','elapsed','exit_code'], x.split('|')[:5])) for x in run(['sacct','-X','-n','-P','-u',user,'-S','now-1days','-o','JobID,JobName%100,State,Elapsed,ExitCode']).splitlines() if x.strip()][-30:]
    except Exception as e:
        recent = []
        warnings.append(str(e))
    lab_activity = group_activity(accounts, nodes, group, account_error)
    running = [j for j in jobs if j['state'] in ['RUNNING','COMPLETING','SUSPENDED']]
    expanded = set()
    for nodelist in set(j['nodelist'] for j in running):
        if nodelist and nodelist != '(null)':
            expanded.update(run(['scontrol','show','hostnames',nodelist]).splitlines())
    return dict(user=user, host=socket.gethostname(), collected_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                jobs=jobs, nodes=nodes, accounts=accounts, group=group, group_gpu_activity=lab_activity, allocations=allocations, allocations_supported=allocations_supported,
                budget_supported=bool(group) and shutil.which('hyakusage') is not None, allocation_error=allocation_error, checkpoint=checkpoint, recent=recent, warnings=warnings,
                usage=dict(nodes=len(expanded), cpus=sum(j['cpus'] for j in running), gpus=sum(j['gpus'] for j in running),
                           running=len(running), pending=sum(j['state']=='PENDING' for j in jobs)))


def storage_bytes(value):
    match = re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*([KMGTPE]?)(?:i?B)?\s*', value, re.I)
    if not match:
        return None
    power = 'KMGTPE'.find(match.group(2).upper()) + 1 if match.group(2) else 0
    return int(float(match.group(1)) * 1024 ** power)


def parse_storage_leaderboard(output, group=''):
    """Read cached per-file-owner accounting from hyakstorage, never walk directories."""
    board = dict(lab=group, path=None, used=None, quota=None,
                 used_bytes=None, quota_bytes=None, used_files=None, quota_files=None, members=[], error=None)
    in_users = False
    for line in output.splitlines():
        heading = re.search(r'Usage report for (\/\S+)', line)
        if heading:
            board['path'] = heading.group(1)
        if 'Usage by user:' in line:
            in_users = True
            continue
        if '│' not in line:
            continue
        cells = [cell.strip() for cell in line.split('│')[1:-1]]
        if len(cells) == 3 and cells[0] == 'Total:':
            disk = re.split(r'\s*/\s*', cells[1])
            if len(disk) == 2:
                board.update(used=disk[0], quota=disk[1],
                             used_bytes=storage_bytes(disk[0]), quota_bytes=storage_bytes(disk[1]))
            counts = re.match(r'([\d,]+)\s*/\s*([\d,]+)', cells[2])
            if counts:
                board.update(used_files=int(counts.group(1).replace(',', '')),
                             quota_files=int(counts.group(2).replace(',', '')))
        elif in_users and len(cells) == 3:
            disk = re.match(r'([\d.]+\s*[KMGTPE]?(?:i?B)?)', cells[1], re.I)
            files = re.match(r'(\d+)', cells[2])
            if not disk:
                continue
            used = disk.group(1).strip()
            amount = storage_bytes(used)
            if amount is None:
                continue
            board['members'].append(dict(user=cells[0], used=used, used_bytes=amount,
                                         files=int(files.group(1)) if files else None))
    if not in_users or board['used_bytes'] is None:
        raise ValueError('The cluster did not return a per-member storage report.')
    return finish_storage_leaderboard(board)


def finish_storage_leaderboard(board):
    board['members'].sort(key=lambda member: (-member['used_bytes'], member['user']))
    for member in board['members']:
        member['percent_of_lab_used'] = (100.0 * member['used_bytes'] / board['used_bytes']
                                         if board['used_bytes'] else 0.0)
    board['collected_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    return board


def storage_amount(amount):
    for power, suffix in ((4, 'TiB'), (3, 'GiB'), (2, 'MiB'), (1, 'KiB')):
        if amount >= 1024 ** power:
            return ('%.1f' % (amount / 1024 ** power)).rstrip('0').rstrip('.') + suffix
    return str(amount) + 'B'


def parse_storage_leaderboard_csv(output, path):
    rows = list(csv.DictReader(io.StringIO(output)))
    total = next((r for r in rows if r.get('type') == 'fileset' and r.get('path') == path), None)
    if total is None:
        raise ValueError('The cluster did not return the fileset quota for ' + path)
    used, quota = int(total['kib_used']) * 1024, int(total['kib_max']) * 1024
    board = dict(lab=os.path.basename(path), path=total['path'], used=storage_amount(used),
                 quota=storage_amount(quota) if quota else None,
                 used_bytes=used, quota_bytes=quota or None, used_files=int(total['files']),
                 quota_files=None, members=[], error=None)
    for row in rows:
        if row.get('type') != 'user' or row.get('path') != total['path']:
            continue
        amount = int(row['kib_used']) * 1024
        board['members'].append(dict(user=row['id'], used=storage_amount(amount),
                                     used_bytes=amount, files=int(row['files'])))
    return finish_storage_leaderboard(board)


def storage_leaderboard(group):
    # Per-member storage needs a site report. This reads UW Hyak's hyakstorage; other sites get a notice.
    if not group:
        return dict(lab=group, members=[], error='Set DASHBOARD_GROUP to rank your group\'s storage by member.')
    if shutil.which('hyakstorage') is None:
        return dict(lab=group, members=[], unsupported=True,
                    error='Per-member storage reports are not available on this cluster.')
    try:
        project = '/gpfs/projects/' + group
        if os.path.isdir(project):
            return parse_storage_leaderboard_csv(run(['hyakstorage', '-c', '-u', '-d', project], 35), project)
        # Explicit group and user view avoids reading other groups' individual usage.
        return parse_storage_leaderboard(run(['hyakstorage', '-u', '-d', group], 35), group)
    except Exception as error:
        return dict(lab=group, members=[], error=str(error))


def money_cents(value):
    amount = Decimal(value.replace('$', '').replace(',', '').strip())
    if not amount.is_finite():
        raise ValueError('Invalid cost in budget report')
    return int((amount * 100).quantize(Decimal('1')))


def parse_account_budget(output, group):
    for row in csv.DictReader(io.StringIO(output)):
        if row.get('account') == group and row.get('user', '').upper() == 'ALL':
            return dict(start=row['budget_start'], end=row['budget_end'], type=row['budget_type'],
                        limit_cents=money_cents(row['budget_usd']), used_cents=money_cents(row['usage_usd']),
                        enforced=row.get('enforce', '').lower() == 'true')
    return None


def parse_budget_usage(output, account_budget, group=''):
    period = re.search(r'Usage User Breakdown \((\d{4}-\d{2}-\d{2}) to (\d{4}-\d{2}-\d{2})\)', output)
    total = re.search(r'Current Billing Cycle TOTAL Usage: [\d,.]+ GPU hours, \$([\d,.]+)', output)
    # Explicit date queries can use a differently titled total; member sums remain authoritative below.
    members = []
    reading = False
    columns = None
    for line in output.splitlines():
        if 'Usage User Breakdown' in line:
            reading = True
        if 'Budget Usage Summary' in line:
            reading = False
        cells = [x.strip() for x in line.split('│')[1:-1]] if '│' in line else []
        if not reading or len(cells) < 2:
            continue
        headers = [cell.upper().strip() for cell in cells]
        if 'USER' in headers and 'JOBS' in headers:
            cost_index = next((i for i, title in enumerate(headers) if 'COST' in title and 'USD' in title), None)
            if cost_index is None:
                raise ValueError('The member usage table has no recognized USD cost column.')
            columns = (headers.index('USER'), headers.index('JOBS'), cost_index)
            continue
        if columns is None:
            raise ValueError('The member usage table header could not be read.')
        user_index, jobs_index, cost_index = columns
        if len(cells) <= max(columns) or not re.fullmatch(r'[\d,]+', cells[jobs_index]) or not re.fullmatch(r'\$[\d,.]+', cells[cost_index]):
            raise ValueError('A member usage row could not be read.')
        members.append(dict(user=cells[user_index], jobs=int(cells[jobs_index].replace(',', '')),
                            cost_cents=money_cents(cells[cost_index])))
    if not period:
        raise ValueError('No per-user budget usage period was returned by hyakusage.')
    members.sort(key=lambda m: (-m['cost_cents'], m['user']))
    spent = money_cents(total.group(1)) if total else sum(m['cost_cents'] for m in members)
    if columns is None or (spent > 0 and not members):
        raise ValueError('The usage report contains spending but no readable member breakdown.')
    return dict(account=group, period_start=period.group(1), period_end=period.group(2),
                spent_cents=spent, budget=account_budget, members=members,
                report=output, collected_at=datetime.datetime.now(datetime.timezone.utc).isoformat())


def budget_usage(group):
    # Billing reports come from UW Hyak's hyakusage (Tillicum). The server only asks where it exists.
    if not group:
        raise ValueError('Set DASHBOARD_GROUP to read group spending.')
    account_budget = parse_account_budget(run(['hyakusage', '-u', 'all', '-a', group, '-p'], 35), group)
    args = ['hyakusage', '-u', 'all', '-a', group]
    if account_budget:
        args += ['-s', account_budget['start'], '-e', min(account_budget['end'], datetime.date.today().isoformat())]
    return parse_budget_usage(run(args, 55), account_budget, group)


def storage(group=''):
    reports = []
    for command in [['hyakstorage'], ['quota','-s']]:
        try:
            reports.append({'command':' '.join(command), 'output':run(command, 55)})
            break
        except Exception as e:
            reports.append({'command':' '.join(command), 'error':str(e)})
    # This is filesystem capacity, not the user's usage or quota.
    try:
        reports.append({'command':'df -h (filesystem-wide capacity)', 'output':run(['df','-h',__import__('os').path.expanduser('~')])})
    except Exception as e:
        reports.append({'error':str(e)})
    return dict(collected_at=datetime.datetime.now(datetime.timezone.utc).isoformat(), reports=reports,
                user=getpass.getuser(), leaderboard=storage_leaderboard(group))

if __name__ == '__main__':
    # Usage: python3 collect.py [--storage | --budget] [--group NAME]
    group = sys.argv[sys.argv.index('--group') + 1] if '--group' in sys.argv else ''
    if group and not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]*', group):
        print(json.dumps({'error': 'Invalid group name'}))
        sys.exit(1)
    try:
        print(json.dumps(budget_usage(group) if '--budget' in sys.argv else storage(group) if '--storage' in sys.argv
                         else snapshot(group)))
    except Exception as e:
        print(json.dumps({'error': str(e)}))
        sys.exit(1)
