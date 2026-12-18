import './style.css';

export const metadata = { title: 'Strate · Observatoire des flux', description: 'Activité, commandes et accès de votre espace multi-tenant.' };
export default function Layout({ children }) {
  return <html lang="fr"><body>{children}</body></html>;
}
