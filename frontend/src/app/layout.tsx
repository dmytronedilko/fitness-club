import type { Metadata } from "next";
import Link from "next/link";
import { UserSwitcher } from "@/components/user";
import "./globals.css";

export const metadata: Metadata = {
  title: "FitClub",
  description: "Фітнес-клуб: тренування, черга очікування, турнікет",
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="uk">
      <body>
        <nav>
          <strong>FitClub</strong>
          <Link href="/">Розклад</Link>
          <Link href="/me">Мої записи</Link>
          <Link href="/staff">Тренер</Link>
          <Link href="/admin">Адміністратор</Link>
          <Link href="/kiosk">Турнікет</Link>
          <UserSwitcher />
        </nav>
        <main>{children}</main>
      </body>
    </html>
  );
}
