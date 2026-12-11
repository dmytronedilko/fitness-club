import './style.css';

export const metadata={title:'РУХ · Фітнес-клуб',description:'Розклад, записи та відвідування клубу'};
export default function Layout({children}){
  return <html lang="uk"><body>{children}</body></html>;
}
