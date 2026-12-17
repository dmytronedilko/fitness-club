/** What the visitor reads for each Problem Details type of the API. */
const MESSAGES: Record<string, string> = {
  "class-full": "Вільних місць немає. Можна стати в чергу очікування.",
  "already-enrolled": "Ви вже записані на це тренування або стоїте в черзі.",
  "class-started": "Тренування вже почалося, запис закрито.",
  "class-cancelled": "Тренування скасовано.",
  "membership-not-usable": "Абонементом скористатися не можна. Оберіть разове заняття.",
  "class-not-found": "Такого тренування немає.",
  "unknown-user": "Сервер не знає цього користувача.",
  "invalid-request": "Сервер відхилив дані запиту.",
  "invalid-cursor": "Список змінився. Оновіть сторінку.",
  "queue-full": "Біля турнікета черга. Спробуйте трохи пізніше.",
  "shutting-down": "Турнікет перезапускається. Спробуйте за кілька секунд.",
  "duplicate-entry": "Цей прохід уже прийнято.",
  "unknown-club": "У цьому клубі немає турнікета.",
  "club-not-found": "Такого залу немає.",
  "entry-not-found": "Такого проходу немає.",
  unauthorized: "Клієнт не має доступу до сервісу турнікета. Перевірте DPC_API_TOKEN.",
  network: "Немає зв'язку із сервером. Перевірте, чи запущений стенд.",
  "not-a-problem": "Сервер тимчасово недоступний. Спробуйте пізніше.",
};

export function messageFor(slug: string): string {
  return MESSAGES[slug] ?? "Не вдалося виконати запит.";
}
