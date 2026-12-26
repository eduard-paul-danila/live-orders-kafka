import { Board } from './board';

// Read on each request, so the same image serves the local and the public version.
export const dynamic = 'force-dynamic';

export default function Page() {
  return <Board note={process.env.DEMO_NOTE} />;
}
