'use client';

import { useEffect, useRef, useState } from 'react';
import { AccessGraph, EventMix, Ranking, Trend } from './charts.js';
import { AccessExplanation, EventTrace, WindowComparison } from './demo.js';

import { Brand, Icon, Login, views } from './interface.js';
import { Relief } from './relief.js';

const number = new Intl.NumberFormat('fr-FR');
const labels = { ACTION: 'Action', ERROR: 'Erreur', ACCESS: 'Accès' };
const clock = value => new Date(value).toLocaleTimeString('fr-FR', { timeZone: 'UTC' });

export default function Dashboard() {
  const [data, setData] = useState(null);
  const [ready, setReady] = useState(false);
  const [notice, setNotice] = useState('');
  const [latency, setLatency] = useState(null);
  const [busy, setBusy] = useState(false);
  const [section, setSection] = useState('activity');
  const view = views.find(item => item.id === section);
  const pending = useRef(new Map());
  const observed = useRef(new Map());
  const [latestId, setLatestId] = useState('');
  const refreshVersion = useRef(0);
  const [waiting, setWaiting] = useState(false);

  async function refresh() {
    const version = refreshVersion.current;
    const response = await fetch('/api/dashboard', { cache: 'no-store' });
    if (response.status === 401) {
      if (version === refreshVersion.current) setData(null);
      return;
    }
    if (!response.ok) throw new Error('Impossible de charger les données.');
    const next = await response.json();
    if (version !== refreshVersion.current) return;
    for (const event of next.activity.events) {
      if (pending.current.delete(event.id)) {
        const elapsed = Math.max(0, Date.now() - new Date(event.eventTime).getTime());
        observed.current.set(event.id, elapsed);
        if (observed.current.size > 30) observed.current.delete(observed.current.keys().next().value);
        setLatency(elapsed);
      }
    }
    setData(next);
    setWaiting(pending.current.size > 0);
  }

  useEffect(() => {
    const update = () => refresh().catch(error => setNotice(error.message)).finally(() => setReady(true));
    update();
    const interval = setInterval(update, 3000);
    return () => clearInterval(interval);
  }, []);

  useEffect(() => {
    const readSection = () => {
      const match = views.find(item => '#' + item.id === window.location.hash);
      setSection(match?.id ?? 'activity');
    };
    readSection();
    window.addEventListener('hashchange', readSection);
    return () => window.removeEventListener('hashchange', readSection);
  }, []);

  async function signIn(event) {
    event.preventDefault();
    if (busy) return;
    setBusy(true);
    const form = new FormData(event.currentTarget);
    setNotice('');
    try {
      const response = await fetch('/api/session', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tenant: form.get('tenant'), password: form.get('password') }) });
      if (!response.ok) throw new Error(response.status === 401 ? 'Identifiants invalides.' : 'Connexion indisponible.');
      refreshVersion.current++;
      await refresh();
    } catch (error) { setNotice(error.message); }
    finally { setBusy(false); }
  }

  async function publish(kind) {
    setNotice('');
    try {
      const response = await fetch('/api/events', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ kind, resource: 'commandes' }) });
      if (!response.ok) throw new Error('Événement non enregistré.');
      const { id } = await response.json();
      pending.current.set(id, true);
      setLatestId(id);
      setWaiting(true);
    } catch (error) { setNotice(error.message); }
  }

  async function signOut() {
    try {
      const response = await fetch('/api/session', { method: 'DELETE' });
      if (!response.ok) throw new Error('Déconnexion indisponible.');
    } catch { setNotice('Déconnexion indisponible.'); return; }
    refreshVersion.current++;
    pending.current.clear();
    observed.current.clear();
    setLatestId('');
    setWaiting(false);
    setLatency(null);
    setData(null);
  }

  if (!data) return <Login ready={ready} busy={busy} notice={notice} onSubmit={signIn}/>;

  const { historical, activity, graph, alerts } = data;
  const orderWindows = historical.map(row => ({ time: row.window.start, revenue: Number(row.revenue_usd), delivered: row.orders_delivered, created: row.orders_created }));
  const activityWindows = activity.windows.map(row => ({ time: row.start, total: row.total, errors: row.errors }))
    .sort((a,b) => a.time.localeCompare(b.time));
  const eventMix = Object.entries(labels).map(([kind,label]) => ({ kind, label, count: activity.counts[kind] ?? 0 }));
  const actions = activity.counts.ACTION ?? 0;
  const errors = activity.counts.ERROR ?? 0;
  const access = activity.counts.ACCESS ?? 0;
  const errorRate = actions + errors + access ? errors / (actions + errors + access) : 0;
  return <>
    <header className="topbar"><div className="bar-inner">
      <a className="identity" href="#activity" aria-label="Strate · Activité"><Brand/></a>
      <nav className="view-tabs" aria-label="Analyses" style={{ '--tab-index': views.indexOf(view), '--tab-count': views.length }}>{views.map(item => <a key={item.id} href={'#' + item.id} aria-current={section === item.id ? 'page' : undefined}><Icon name={item.id} size={16}/>{item.label}</a>)}</nav>
      <div className="account"><span className="tenant-label"><Icon name="layers" size={16}/>{data.tenant}</span><button className="exit" onClick={signOut} aria-label="Déconnexion" title="Déconnexion"><Icon name="logout" size={17}/></button></div>
    </div></header>
    <main className="workspace">
      <div className="view-hero">
        <Relief variant="banner"/>
        <div className="hero-content" key={section}><p className="kicker"><i className="signal"/>{data.tenant} <span>/</span> {data.market}</p><h1>{view.title}</h1><p>{view.description}</p></div>
      </div>
      {notice && <p className="form-error" role="alert">{notice}</p>}
      <section hidden={section !== 'activity'} aria-label="Activité">
        <div className="section-heading"><h2>Vue d’ensemble</h2><span className="update-time"><Icon name="time" size={15}/>{activity.updatedAt ? `Dernier calcul · ${clock(activity.updatedAt)} UTC` : 'En attente du premier calcul'}</span></div>
        <div className="cards"><Metric icon="activity" label="Actions" value={actions}/><Metric icon="shield" label="Accès aux ressources" value={access}/><Metric icon="alert" label="Erreurs" value={errors}/><Metric icon="ratio" label="Part des erreurs" value={new Intl.NumberFormat('fr-FR', {style:'percent', maximumFractionDigits:1}).format(errorRate)}/></div>
        <div className="active-charts">
          <Trend title="Activité et erreurs" unit="Événements" rows={activityWindows} series={[{key:'total', label:'Total'}, {key:'errors', label:'Erreurs'}]}/>
          <EventMix rows={eventMix}/>
        </div>
        <div className="panel">
          <div className="panelhead"><h3>Événements récents</h3><div className="buttons">{Object.entries(labels).map(([kind, label]) => <button key={kind} onClick={() => publish(kind)}>Simuler {label.toLowerCase()}</button>)}</div></div>
          <p className="muted" role="status">{waiting ? 'Événement enregistré. En attente du calcul Spark…' : latency !== null ? `Visible après ${(latency/1000).toFixed(2)} s depuis l’enregistrement.` : 'La vue se rafraîchit toutes les trois secondes.'}</p>
          {activity.events.length ? <div className="scroll"><table><thead><tr><th>Heure UTC</th><th>Type</th><th>Ressource</th></tr></thead><tbody>{activity.events.slice(0,8).map(row => <tr key={row.id}><td>{clock(row.eventTime)}</td><td><span className="event-tag" data-kind={row.kind}>{labels[row.kind]}</span></td><td>{row.resource}</td></tr>)}</tbody></table></div> : <p className="empty">Les événements traités par Spark apparaîtront ici.</p>}
        </div>
        <EventTrace key={latestId} trace={data.trace} events={activity.events} observed={observed.current} latestId={latestId}/>
      </section>
      <section hidden={section !== 'orders'} aria-label="Commandes"><div className="section-heading"><h2>Indicateurs de commandes</h2><span className="update-time">Historique DoorDash</span></div>
        <div className="paired-charts">
          <Trend title="Chiffre d’affaires" unit="USD" rows={orderWindows} series={[{key:'revenue', label:'Chiffre d’affaires'}]}/>
          <Trend title="Volume de commandes" unit="Commandes" rows={orderWindows} series={[{key:'delivered', label:'Livrées'}, {key:'created', label:'Créées'}]}/>
        </div>
        <WindowComparison rows={orderWindows}/>
      </section>
      <section hidden={section !== 'graph'} aria-label="Graphe des accès"><div className="section-heading"><h2>Structure des accès</h2><span className="update-time">Simulation GraphFrames</span></div>
        {graph && <div className="cards"><Metric icon="graph" label="Sommets" value={graph.vertices}/><Metric icon="activity" label="Arêtes" value={graph.edges}/><Metric icon="layers" label="Ressources" value={graph.resources}/><Metric icon="alert" label="Alertes de simulation" value={alerts.length}/></div>}
        <div className="panel"><h3>Alertes à examiner</h3>{alerts.length ? <ul>{alerts.slice(0,8).map(row => <li key={row.id}><code>{row.id}</code> · {row.rule}</li>)}</ul> : <p className="empty">Aucune alerte pour ce tenant.</p>}</div>
        <div className="active-charts">
          <AccessGraph graph={data.accessGraph}/>
          <Ranking title="Sommets les plus centraux · PageRank" rows={data.rankings} name={row => row.id.replace(data.tenant + ':','')} value={row => row.pagerank} color="#6654cc"/>
        </div>
        <AccessExplanation graph={data.accessGraph}/>
      </section>
    </main>
  </>;
}

function Metric({ icon, label, value }) {
  return <article className="metric"><div className="metric-label"><span>{label}</span><i><Icon name={icon} size={18}/></i></div><strong key={value}>{typeof value === 'number' ? number.format(value) : value}</strong></article>;
}
