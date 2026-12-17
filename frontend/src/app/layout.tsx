import type { Metadata } from "next";
import { Navigation } from "@/components/user";
import "./globals.css";

export const metadata: Metadata = {
  title: "FitClub",
  description: "Фітнес-клуб: тренування, черга очікування, турнікет",
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="uk">
      <body>
        <Navigation />
        <main>{children}</main>
      </body>
    </html>
  );
}
