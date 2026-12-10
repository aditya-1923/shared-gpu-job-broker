import { useCallback, useEffect, useMemo, useState } from 'react';
import axios from 'axios';
import {
  Alert, AppBar, Box, Button, Card, CardContent, Checkbox, Chip, Container, Dialog,
  DialogActions, DialogContent, DialogTitle, Divider, FormControlLabel, Grid, LinearProgress,
  MenuItem, Paper, Stack, Table, TableBody, TableCell, TableHead, TableRow,
  Tabs, Tab, TextField, Toolbar, Typography
} from '@mui/material';
import MemoryIcon from '@mui/icons-material/Memory';
import RefreshIcon from '@mui/icons-material/Refresh';
import PlayArrowIcon from '@mui/icons-material/PlayArrow';
import AddIcon from '@mui/icons-material/Add';
import ReplayIcon from '@mui/icons-material/Replay';
import CancelOutlinedIcon from '@mui/icons-material/CancelOutlined';

const api = axios.create({ baseURL: import.meta.env.VITE_API_URL || 'http://localhost:8000', timeout: 15000 });
type Job = { job_id: string; team: string; gpus: number; estimated_minutes: number; priority: string; status: string; node_id: string | null; submitted_at: string; started_at?: string | null; finished_at?: string | null; launch_attempts?: number };
type GpuNode = { node_id: string; type: string; tenant_team: string | null; gpus: number; used_gpus: number; free_gpus: number; hourly_rate: number; status: string; interruptible: boolean; launched_at: string; ready_at: string | null; eviction_at: string | null };
type TeamCost = { team: string; gpu_hours: number; allocated_cost: number };
type Costs = { total_cost: number; platform_idle_cost: number; teams: TeamCost[] };
type TeamReplay = { jobs: number; started_jobs: number; queued_at_end: number; succeeded_jobs: number; failed_jobs: number; cancelled_jobs: number; wait_p50_minutes: number; wait_p90_minutes: number; wait_p95_minutes: number; gpu_hours: number; allocated_cost: number };
type ReplayResult = { policy: string; accepted_jobs: number; rejected_rows: number; anomalies: { row: number; reason: string }[]; teams: Record<string, TeamReplay>; total_nodes: number; max_concurrent_nodes: number; total_cost: number; platform_idle_cost: number; launch_attempts: number; note: string };
type ReplayResponse = { selected: ReplayResult; comparison: ReplayResult; comparison_policy: string };

const money = (value?: number) => `$${(value ?? 0).toFixed(2)}`;
const shortId = (value: string) => value.slice(0, 8);
const statusColor = (status: string): 'success' | 'warning' | 'error' | 'default' | 'info' => ({ running: 'success', ready: 'success', queued: 'warning', provisioning: 'info', failed: 'error', cancelled: 'default', succeeded: 'success', terminated: 'default' }[status] as any) || 'default';

function Metric({ label, value, helper }: { label: string; value: string | number; helper?: string }) {
  return <Card sx={{ height: '100%' }}><CardContent><Typography color="text.secondary" variant="body2">{label}</Typography><Typography variant="h4" fontWeight={750} sx={{ my: .5 }}>{value}</Typography>{helper && <Typography variant="caption" color="text.secondary">{helper}</Typography>}</CardContent></Card>;
}

export default function App() {
  const [jobs, setJobs] = useState<Job[]>([]);
  const [nodes, setNodes] = useState<GpuNode[]>([]);
  const [costs, setCosts] = useState<Costs | null>(null);
  const [clock, setClock] = useState('');
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);
  const [tab, setTab] = useState(0);
  const [statusFilter, setStatusFilter] = useState('all');
  const [dialogOpen, setDialogOpen] = useState(false);
  const [team, setTeam] = useState('vision');
  const [gpus, setGpus] = useState(1);
  const [estimate, setEstimate] = useState(30);
  const [priority, setPriority] = useState('normal');
  const [advance, setAdvance] = useState(30);
  const [replay, setReplay] = useState<ReplayResponse | null>(null);
  const [replayPolicy, setReplayPolicy] = useState('fair');
  const [includeInterruptible, setIncludeInterruptible] = useState(false);

  const refresh = useCallback(async () => {
    setLoading(true);
    try {
      const [jobResponse, nodeResponse, costResponse, clockResponse] = await Promise.all([
        api.get('/api/jobs?limit=500'), api.get('/api/nodes'), api.get('/api/costs'), api.get('/api/clock')
      ]);
      setJobs(jobResponse.data); setNodes(nodeResponse.data); setCosts(costResponse.data);
      setClock(clockResponse.data.simulated_time); setError('');
    } catch (e: any) { setError(e?.response?.data?.detail || e?.message || 'Unable to reach API'); }
    finally { setLoading(false); }
  }, []);

  useEffect(() => { void refresh(); const timer = window.setInterval(() => void refresh(), 5000); return () => window.clearInterval(timer); }, [refresh]);

  const filteredJobs = useMemo(() => statusFilter === 'all' ? jobs : jobs.filter(job => job.status === statusFilter), [jobs, statusFilter]);
  const queued = jobs.filter(job => job.status === 'queued').length;
  const running = jobs.filter(job => job.status === 'running').length;
  const totalGpus = nodes.reduce((sum, node) => sum + node.gpus, 0);
  const usedGpus = nodes.reduce((sum, node) => sum + node.used_gpus, 0);

  async function submitJob() {
    try {
      await api.post('/api/jobs', { team: team.trim(), gpus, estimated_minutes: estimate, priority, idempotency_key: crypto.randomUUID() });
      setDialogOpen(false); await refresh();
    } catch (e: any) { setError(e?.response?.data?.detail || e.message); }
  }
  async function cancelJob(jobId: string) {
    try { await api.post(`/api/jobs/${jobId}/cancel`); await refresh(); }
    catch (e: any) { setError(e?.response?.data?.detail || e.message); }
  }
  async function advanceClock() {
    try { await api.post('/api/simulation/advance', { minutes: advance }); await refresh(); }
    catch (e: any) { setError(e?.response?.data?.detail || e.message); }
  }
  async function runReplay() {
    try {
      const response = await api.post('/api/replay', { policy: replayPolicy, idle_timeout_minutes: 10, include_interruptible: includeInterruptible });
      setReplay(response.data); setTab(2); setError('');
    } catch (e: any) { setError(e?.response?.data?.detail || e.message); }
  }

  return <Box sx={{ minHeight: '100vh', bgcolor: 'background.default' }}>
    <AppBar position="sticky" elevation={0} color="inherit" sx={{ borderBottom: 1, borderColor: 'divider' }}>
      <Toolbar><Stack direction="row" alignItems="center" spacing={1.5} sx={{ flexGrow: 1 }}><Box sx={{ bgcolor: 'primary.main', color: 'white', p: 1, borderRadius: 2, display: 'flex' }}><MemoryIcon /></Box><Box><Typography fontWeight={800}>Northwind Labs</Typography><Typography variant="caption" color="text.secondary">Shared GPU Job Broker</Typography></Box></Stack><Chip label="SIMULATION" color="info" variant="outlined" size="small"/><Button onClick={() => void refresh()} startIcon={<RefreshIcon />} sx={{ ml: 1 }}>Refresh</Button></Toolbar>
    </AppBar>
    <Container maxWidth="xl" sx={{ py: 4 }}>
      <Stack direction={{ xs: 'column', md: 'row' }} justifyContent="space-between" alignItems={{ md: 'center' }} spacing={2} mb={3}>
        <Box><Typography variant="h4" fontWeight={800}>Compute overview</Typography><Typography color="text.secondary">Virtual clock · {clock ? new Date(clock).toLocaleString() : 'Loading…'}</Typography></Box>
        <Stack direction="row" spacing={1}><Button variant="outlined" startIcon={<ReplayIcon />} onClick={runReplay}>Replay trace</Button><Button variant="contained" startIcon={<AddIcon />} onClick={() => setDialogOpen(true)}>Submit job</Button></Stack>
      </Stack>
      {error && <Alert severity="error" onClose={() => setError('')} sx={{ mb: 2 }}>{error}</Alert>}
      {loading && <LinearProgress sx={{ mb: 2, borderRadius: 2 }} />}
      <Grid container spacing={2} mb={3}>
        <Grid item xs={6} md={3}><Metric label="Total jobs" value={jobs.length} helper="Latest 500 records" /></Grid>
        <Grid item xs={6} md={3}><Metric label="Queued" value={queued} helper="Waiting for GPU capacity" /></Grid>
        <Grid item xs={6} md={3}><Metric label="Running" value={running} helper="Currently consuming GPUs" /></Grid>
        <Grid item xs={6} md={3}><Metric label="Active nodes" value={nodes.length} helper={`${usedGpus}/${totalGpus} GPUs allocated`} /></Grid>
      </Grid>
      <Paper sx={{ borderRadius: 3, overflow: 'hidden' }}>
        <Tabs value={tab} onChange={(_, value) => setTab(value)} sx={{ px: 2, borderBottom: 1, borderColor: 'divider' }}>
          <Tab label="Jobs & queue" /><Tab label="GPU nodes & costs" /><Tab label="Trace analysis" />
        </Tabs>
        {tab === 0 && <Box sx={{ p: { xs: 1, md: 3 } }}>
          <Stack direction={{ xs: 'column', sm: 'row' }} alignItems={{ sm: 'center' }} justifyContent="space-between" spacing={2} mb={2}><Box><Typography variant="h6" fontWeight={750}>Job lifecycle</Typography><Typography variant="body2" color="text.secondary">Submit, monitor and cancel simulated workloads.</Typography></Box><TextField select size="small" label="Status" value={statusFilter} onChange={e => setStatusFilter(e.target.value)} sx={{ minWidth: 160 }}>{['all', 'queued', 'running', 'succeeded', 'failed', 'cancelled'].map(value => <MenuItem key={value} value={value}>{value === 'all' ? 'All statuses' : value}</MenuItem>)}</TextField></Stack>
          <Box sx={{ overflowX: 'auto' }}><Table size="small"><TableHead><TableRow>{['Job ID', 'Team', 'GPU', 'Priority', 'Status', 'Node', 'Submitted', 'Action'].map(label => <TableCell key={label}>{label}</TableCell>)}</TableRow></TableHead><TableBody>
            {filteredJobs.length === 0 ? <TableRow><TableCell colSpan={8} align="center"><Typography color="text.secondary" py={4}>No jobs match this filter.</Typography></TableCell></TableRow> : filteredJobs.map(job => <TableRow hover key={job.job_id}><TableCell sx={{ fontFamily: 'monospace' }}>{shortId(job.job_id)}</TableCell><TableCell>{job.team}</TableCell><TableCell>{job.gpus}</TableCell><TableCell><Chip size="small" variant="outlined" label={job.priority} /></TableCell><TableCell><Chip size="small" color={statusColor(job.status)} label={job.status} /></TableCell><TableCell sx={{ fontFamily: 'monospace' }}>{job.node_id ? shortId(job.node_id) : '—'}</TableCell><TableCell>{new Date(job.submitted_at).toLocaleTimeString()}</TableCell><TableCell>{['queued', 'running'].includes(job.status) && <Button size="small" color="error" startIcon={<CancelOutlinedIcon />} onClick={() => void cancelJob(job.job_id)}>Cancel</Button>}</TableCell></TableRow>)}
          </TableBody></Table></Box>
        </Box>}
        {tab === 1 && <Box sx={{ p: { xs: 1, md: 3 } }}>
          <Typography variant="h6" fontWeight={750} mb={2}>GPU capacity</Typography>
          <Grid container spacing={2} mb={3}>{nodes.map(node => <Grid item xs={12} md={6} lg={4} key={node.node_id}><Card variant="outlined"><CardContent><Stack direction="row" justifyContent="space-between" alignItems="center"><Typography fontWeight={750}>{node.type}</Typography><Chip size="small" color={statusColor(node.status)} label={node.status} /></Stack><Typography variant="caption" color="text.secondary" sx={{ fontFamily: 'monospace' }}>{node.node_id}</Typography><Typography variant="caption" display="block" color="text.secondary">Team isolation: {node.tenant_team || 'unassigned'}</Typography><Stack direction="row" justifyContent="space-between" mt={2}><Typography variant="body2">GPU allocation</Typography><Typography variant="body2" fontWeight={700}>{node.used_gpus}/{node.gpus}</Typography></Stack><LinearProgress variant="determinate" value={node.gpus ? node.used_gpus / node.gpus * 100 : 0} sx={{ height: 8, borderRadius: 5, my: 1 }} /><Stack direction="row" justifyContent="space-between"><Typography variant="caption" color="text.secondary">{node.free_gpus} free</Typography><Typography variant="caption" fontWeight={700}>{money(node.hourly_rate)}/hour</Typography></Stack>{node.interruptible && <Chip size="small" sx={{ mt: 1 }} color="warning" label="Interruptible" />}{node.eviction_at && <Typography variant="caption" display="block" color="warning.main">Eviction notice: {new Date(node.eviction_at).toLocaleTimeString()}</Typography>}</CardContent></Card></Grid>)}{nodes.length === 0 && <Grid item xs={12}><Alert severity="info">No active nodes. Submit a job to provision GPU capacity.</Alert></Grid>}</Grid>
          <Divider sx={{ my: 3 }} /><Typography variant="h6" fontWeight={750} mb={2}>Cost attribution</Typography>
          <Grid container spacing={2} mb={2}><Grid item xs={12} md={4}><Metric label="Total node cost" value={money(costs?.total_cost)} helper="Includes startup and minimum billing" /></Grid><Grid item xs={12} md={4}><Metric label="Platform idle cost" value={money(costs?.platform_idle_cost)} helper="Idle and unallocated capacity" /></Grid><Grid item xs={12} md={4}><Metric label="Team GPU-hours" value={(costs?.teams.reduce((sum, t) => sum + t.gpu_hours, 0) ?? 0).toFixed(2)} helper="Requested GPU-hours consumed" /></Grid></Grid>
          <Table size="small"><TableHead><TableRow><TableCell>Team</TableCell><TableCell align="right">GPU-hours</TableCell><TableCell align="right">Allocated cost</TableCell></TableRow></TableHead><TableBody>{costs?.teams.map(row => <TableRow key={row.team}><TableCell>{row.team}</TableCell><TableCell align="right">{row.gpu_hours.toFixed(2)}</TableCell><TableCell align="right">{money(row.allocated_cost)}</TableCell></TableRow>)}</TableBody></Table>
          <Divider sx={{ my: 3 }} /><Typography variant="h6" fontWeight={750}>Simulation controls</Typography><Typography color="text.secondary" variant="body2" mb={2}>Advance virtual time; no real waiting or cloud resources are used.</Typography><Stack direction={{ xs: 'column', sm: 'row' }} spacing={1}><TextField size="small" type="number" label="Minutes" value={advance} onChange={e => setAdvance(Math.max(1, Number(e.target.value)))} sx={{ width: 150 }} /><Button variant="contained" startIcon={<PlayArrowIcon />} onClick={() => void advanceClock()}>Advance clock</Button></Stack>
        </Box>}
        {tab === 2 && <Box sx={{ p: { xs: 1, md: 3 } }}>
          <Stack direction={{ xs: 'column', md: 'row' }} justifyContent="space-between" alignItems={{ md: 'center' }} spacing={2} mb={2}><Box><Typography variant="h6" fontWeight={750}>Synthetic trace replay</Typography><Typography variant="body2" color="text.secondary">Compare team-aware fair scheduling against priority FIFO.</Typography></Box><Stack direction="row" spacing={1} alignItems="center"><FormControlLabel control={<Checkbox checked={includeInterruptible} onChange={e => setIncludeInterruptible(e.target.checked)} size="small" />} label="Interruptible nodes" /><TextField select size="small" label="Primary policy" value={replayPolicy} onChange={e => setReplayPolicy(e.target.value)} sx={{ minWidth: 150 }}><MenuItem value="fair">Team-aware fair</MenuItem><MenuItem value="priority_fifo">Priority FIFO</MenuItem></TextField><Button variant="contained" onClick={() => void runReplay()}>Run replay</Button></Stack></Stack>
          <Alert severity="info" sx={{ mb: 2 }}>Replay is isolated from live jobs. Invalid GPU requests are reported, not silently rounded. Failed and cancelled valid jobs still contribute wait time and GPU usage.</Alert>
          {!replay ? <Typography color="text.secondary" py={4} textAlign="center">Run the trace replay to see policy comparison and per-team percentiles.</Typography> : <>
            <Grid container spacing={2} mb={3}><Grid item xs={6} md={3}><Metric label={`${replay.selected.policy} cost`} value={money(replay.selected.total_cost)} helper={`${replay.selected.total_nodes} nodes launched`} /></Grid><Grid item xs={6} md={3}><Metric label="Alternative cost" value={money(replay.comparison.total_cost)} helper={`${replay.comparison.total_nodes} nodes launched`} /></Grid><Grid item xs={6} md={3}><Metric label="Accepted jobs" value={replay.selected.accepted_jobs} helper={`${replay.selected.rejected_rows} invalid rows`} /></Grid><Grid item xs={6} md={3}><Metric label="Platform idle cost" value={money(replay.selected.platform_idle_cost)} helper="Selected policy" /></Grid></Grid>
            <Typography fontWeight={750} mb={1}>Per-team outcomes, wait-time percentiles and cost · minutes</Typography><Box sx={{ overflowX: 'auto' }}><Table size="small"><TableHead><TableRow><TableCell>Team</TableCell><TableCell align="right">Jobs</TableCell><TableCell align="right">Failed</TableCell><TableCell align="right">Cancelled</TableCell><TableCell align="right">Selected p50</TableCell><TableCell align="right">Selected p90</TableCell><TableCell align="right">Selected p95</TableCell><TableCell align="right">Alternative p50</TableCell><TableCell align="right">Alternative p90</TableCell><TableCell align="right">Alternative p95</TableCell><TableCell align="right">GPU-hours</TableCell><TableCell align="right">Selected cost</TableCell><TableCell align="right">Alternative cost</TableCell></TableRow></TableHead><TableBody>{Object.entries(replay.selected.teams).map(([name, data]) => { const alternative = replay.comparison.teams[name]; return <TableRow key={name}><TableCell>{name}</TableCell><TableCell align="right">{data.jobs}</TableCell><TableCell align="right">{data.failed_jobs}</TableCell><TableCell align="right">{data.cancelled_jobs}</TableCell><TableCell align="right">{data.wait_p50_minutes}</TableCell><TableCell align="right">{data.wait_p90_minutes}</TableCell><TableCell align="right">{data.wait_p95_minutes}</TableCell><TableCell align="right">{alternative.wait_p50_minutes}</TableCell><TableCell align="right">{alternative.wait_p90_minutes}</TableCell><TableCell align="right">{alternative.wait_p95_minutes}</TableCell><TableCell align="right">{data.gpu_hours}</TableCell><TableCell align="right">{money(data.allocated_cost)}</TableCell><TableCell align="right">{money(alternative.allocated_cost)}</TableCell></TableRow>; })}</TableBody></Table></Box>
            <Typography fontWeight={750} mt={3} mb={1}>Policy comparison</Typography><Table size="small"><TableHead><TableRow><TableCell>Metric</TableCell><TableCell align="right">{replay.selected.policy}</TableCell><TableCell align="right">{replay.comparison.policy}</TableCell></TableRow></TableHead><TableBody>{[['Total cost', money(replay.selected.total_cost), money(replay.comparison.total_cost)], ['Platform idle cost', money(replay.selected.platform_idle_cost), money(replay.comparison.platform_idle_cost)], ['Nodes launched', replay.selected.total_nodes, replay.comparison.total_nodes], ['Launch attempts', replay.selected.launch_attempts, replay.comparison.launch_attempts], ['Maximum concurrent nodes', replay.selected.max_concurrent_nodes, replay.comparison.max_concurrent_nodes]].map(row => <TableRow key={row[0]}><TableCell>{row[0]}</TableCell><TableCell align="right">{row[1]}</TableCell><TableCell align="right">{row[2]}</TableCell></TableRow>)}</TableBody></Table>
            {replay.selected.anomalies.length > 0 && <Alert severity="warning" sx={{ mt: 2 }}>Excluded {replay.selected.anomalies.length} malformed or unsupported rows: {replay.selected.anomalies.map(a => `row ${a.row} (${a.reason})`).join('; ')}</Alert>}
            <Typography variant="caption" color="text.secondary" display="block" mt={2}>{replay.selected.note}</Typography>
          </>}
        </Box>}
      </Paper>
      <Paper sx={{ mt: 2, p: 2, borderRadius: 3 }}><Stack direction={{ xs: 'column', md: 'row' }} alignItems={{ md: 'center' }} justifyContent="space-between" spacing={1}><Typography variant="body2" color="text.secondary">Simulated environment only · No real GPU instances are created or billed.</Typography><Typography variant="caption" color="text.secondary">API: {import.meta.env.VITE_API_URL || 'http://localhost:8000'}</Typography></Stack></Paper>
    </Container>
    <Dialog open={dialogOpen} onClose={() => setDialogOpen(false)} fullWidth maxWidth="sm"><DialogTitle>Submit compute job</DialogTitle><DialogContent><Stack spacing={2} sx={{ pt: 1 }}><TextField label="Team" value={team} onChange={e => setTeam(e.target.value)} inputProps={{ maxLength: 100 }} /><TextField select label="GPUs required" value={gpus} onChange={e => setGpus(Number(e.target.value))}>{[1, 2, 4, 8].map(value => <MenuItem key={value} value={value}>{value} GPU(s)</MenuItem>)}</TextField><TextField type="number" label="Estimated duration (minutes)" value={estimate} onChange={e => setEstimate(Math.max(1, Number(e.target.value)))} inputProps={{ min: 1, max: 10080 }} /><TextField select label="Priority" value={priority} onChange={e => setPriority(e.target.value)}>{['low', 'normal', 'high'].map(value => <MenuItem key={value} value={value}>{value}</MenuItem>)}</TextField><Typography variant="caption" color="text.secondary">A unique idempotency key is generated for each submission to protect against duplicate requests.</Typography></Stack></DialogContent><DialogActions><Button onClick={() => setDialogOpen(false)}>Close</Button><Button variant="contained" disabled={!team.trim() || estimate < 1} onClick={() => void submitJob()}>Submit job</Button></DialogActions></Dialog>
  </Box>;
}
