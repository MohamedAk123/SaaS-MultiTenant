'use client';

import { useState } from 'react';
import { Relief } from './relief.js';

const glyphs = {
  activity: <path d="M2 12h5l3-8 4 16 3-8h5" />,
  orders: <><path d="M4 20h16M6 15V9m6 6V4m6 11v-5" /></>,
  graph: <><circle cx="5" cy="12" r="2.5"/><circle cx="18" cy="5" r="2.5"/><circle cx="18" cy="19" r="2.5"/><path d="m7.5 11 8-4.5m-8 7 8 4.5"/></>,
  layers: <><path d="m3 8 9-5 9 5-9 5zM3 12l9 5 9-5M3 16l9 5 9-5"/></>,
  lock: <><rect x="5" y="10" width="14" height="11" rx="2.5"/><path d="M8 10V7a4 4 0 0 1 8 0v3m-4 5v2"/></>,
  arrow: <path d="M4 12h15m-6-6 6 6-6 6"/>,
  chevron: <path d="m7 10 5 5 5-5"/>,
  eye: <><path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12Z"/><circle cx="12" cy="12" r="2.5"/></>,
  eyeOff: <><path d="m3 3 18 18M9.5 5.4A10 10 0 0 1 12 5c6 0 10 7 10 7a17 17 0 0 1-3 3.7M6 7C3.5 9.2 2 12 2 12s4 7 10 7c1.7 0 3.2-.5 4.5-1.2"/></>,
  shield: <><path d="m12 3 8 3v5c0 5-3 8-8 10-5-2-8-5-8-10V6z"/><path d="m8.5 12 2.4 2.4 4.6-5"/></>,
  logout: <><path d="M10 4H5v16h5m-1-8h12m-5-5 5 5-5 5"/></>,
  alert: <><path d="m12 3 10 17H2zM12 9v4"/><circle cx="12" cy="16.5" r=".6"/></>,
  ratio: <><path d="m5 19 14-14"/><circle cx="7" cy="7" r="2.5"/><circle cx="17" cy="17" r="2.5"/></>,
  time: <><circle cx="12" cy="12" r="9"/><path d="M12 6v6l4 2"/></>,
};

export function Icon({ name, size = 18 }) {
  return <svg aria-hidden="true" width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round">{glyphs[name]}</svg>;
}

export function Brand() {
  return <span className="brand"><span className="brand-mark" aria-hidden="true"><i/><i/><i/></span>Strate</span>;
}

export const views = [
  { id: 'activity', label: 'Activité', title: 'Activité de l’application', description: 'Événements, erreurs et suivi du traitement en temps réel.' },
  { id: 'orders', label: 'Commandes', title: 'Historique des commandes', description: 'Revenus et volumes DoorDash par fenêtre de dix minutes.' },
  { id: 'graph', label: 'Accès', title: 'Graphe des accès', description: 'Relations entre utilisateurs, rôles et restaurants de votre espace.' },
];

export function Login({ ready, busy, notice, onSubmit }) {
  const [visible, setVisible] = useState(false);
  return <div className="entrance">
    <header className="topbar"><div className="bar-inner"><div className="identity"><Brand/><span className="product-name">Observatoire de données</span></div><span className="private-label"><Icon name="shield" size={15}/> Accès privé</span></div></header>
    <main className="login-grid">
      <section className="cover">
        <Relief variant="cover"/>
        <div className="cover-copy">
          <p className="kicker"><i className="signal"/>Plateforme multi-tenant</p>
          <h1>L’observatoire<br/><em>des flux.</em></h1>
          <p>Activité, commandes et accès réunis<br className="wide-break"/> dans un même espace d’analyse.</p>
        </div>
        <div className="pipeline"><span>Pipeline de données</span><div>PostgreSQL <Icon name="arrow" size={15}/> Kafka <Icon name="arrow" size={15}/> Spark</div></div>
      </section>
      <section className="login-side" aria-labelledby="login-title">
        <form onSubmit={onSubmit} className="login-form" aria-busy={busy || !ready}>
          <div className="form-symbol"><Icon name="layers" size={26}/></div>
          <h2 id="login-title">Connexion</h2>
          <p className="form-intro">Connectez-vous à votre espace d’analyse.</p>
          <label htmlFor="tenant">Espace de travail</label>
          <div className="field"><Icon name="layers"/><select id="tenant" name="tenant">{Array.from({length:6}, (_, i) => <option key={i}>tenant-{i+1}</option>)}</select><span className="field-tail"><Icon name="chevron" size={16}/></span></div>
          <label htmlFor="password">Mot de passe</label>
          <div className="field"><Icon name="lock"/><input id="password" type={visible ? 'text' : 'password'} placeholder="Votre mot de passe" name="password" required autoComplete="current-password"/><button className="eye" type="button" aria-label={visible ? 'Masquer le mot de passe' : 'Afficher le mot de passe'} aria-pressed={visible} onClick={() => setVisible(value => !value)}><Icon name={visible ? 'eyeOff' : 'eye'}/></button></div>
          {notice && <p role="alert" className="form-error">{notice}</p>}
          <button className="primary" disabled={!ready || busy}><span>{!ready ? 'Chargement…' : busy ? 'Connexion en cours…' : 'Se connecter'}</span><Icon name="arrow"/></button>
          <p className="privacy-note"><Icon name="shield" size={16}/>Les données sont isolées par espace de travail.</p>
        </form>
      </section>
    </main>
  </div>;
}
