/** What the visitor reads for each Problem Details type of the API. */
const MESSAGES: Record<string, string> = {
  "class-full": "Вільних місць немає. Можна стати в чергу очікування.",
  "already-enrolled": "Ви вже записані на це тренування або стоїте в черзі.",
  "class-started": "Тренування вже почалося, запис закрито.",
  "class-cancelled": "Тренування скасовано.",
  "membership-not-usable": "Абонементом скористатися не можна. Оберіть разове заняття.",
  "class-not-found": "Такого тренування немає.",
  unauthenticated: "Сеанс закінчився або ви не увійшли. Увійдіть знову.",
  "invalid-credentials": "Неправильний логін або пароль.",
  "too-many-login-attempts": "Забагато невдалих спроб входу. Зачекайте кілька хвилин.",
  "login-unavailable": "Вхід тимчасово недоступний. Спробуйте трохи пізніше.",
  "staff-only": "Ця дія доступна лише тренеру.",
  "cross-origin-request": "Сервер приймає зміни лише з офіційного клієнта.",
  "invalid-request": "Сервер відхилив дані запиту.",
  "invalid-cursor": "Список змінився. Оновіть сторінку.",
  "too-many-requests": "Забагато дій за хвилину. Зачекайте трохи й спробуйте знову.",
  "enrollment-not-active": "Цей запис уже не активний. Оновіть сторінку.",
  "enrollment-not-found": "Такого запису немає.",
  "version-mismatch": "Запис щойно змінився. Перевірте його стан і повторіть.",
  "no-open-offer": "Зараз немає пропозиції, яку можна прийняти.",
  "offer-expired": "Час на прийняття пропозиції минув.",
  "visit-already-charged": "Для цього запису списання вже виконується або виконане.",
  "not-a-membership-enrollment": "Цей запис оплачено як разове заняття, списувати з абонемента не потрібно.",
  "operation-not-found": "Такої операції немає.",
  "cursor-expired": "Історія сповіщень до цього місця вже не зберігається. Показано актуальний стан.",
  "queue-full": "Біля турнікета черга. Спробуйте трохи пізніше.",
  "shutting-down": "Турнікет перезапускається. Спробуйте за кілька секунд.",
  "duplicate-entry": "Цей прохід уже прийнято.",
  "idempotency-key-reuse": "Цей ключ повтору вже використано для іншого проходу.",
  "idempotency-key-invalid": "Некоректний ключ повтору.",
  "unknown-club": "У цьому клубі немає турнікета.",
  "club-not-found": "Такого залу немає.",
  "entry-not-found": "Такого проходу немає.",
  "compute-busy": "Сервер зараз рахує інші прогнози. Зачекайте секунду й повторіть.",
  "invalid-interval": "Початок проміжку має бути раніше за кінець, обидва в межах доби.",
  "no-classes": "У вибраному горизонті немає тренувань.",
  unauthorized: "Клієнт не має доступу до сервісу турнікета. Перевірте DPC_API_TOKEN.",
  network: "Немає зв'язку із сервером. Перевірте, чи запущений стенд.",
  "not-a-problem": "Сервер тимчасово недоступний. Спробуйте пізніше.",
};

/** Why a long operation failed: the reason the worker wrote down. */
const REASONS: Record<string, string> = {
  "абонемент вичерпано": "Система абонементів відмовила: абонемент вичерпано.",
  "external-unavailable": "Система абонементів недоступна. Заняття не списано, спробуйте пізніше.",
  "no-class-credits-left": "Заняття на абонементі закінчилися, поки операція виконувалась.",
};

export function reasonFor(reason: string | null): string {
  return (reason && REASONS[reason]) || "Заняття не списано.";
}

export function messageFor(slug: string): string {
  return MESSAGES[slug] ?? "Не вдалося виконати запит.";
}

/** The sentence of a notification. `offer` is how long the offered seat is held, already formatted. */
export function notificationText(kind: string, offer?: string): string {
  switch (kind) {
    case "enrollment.confirmed":
      return "Запис підтверджено.";
    case "seat.offered":
      return offer ? `Вам запропоновано місце. Прийняти можна ще ${offer}.` : "Вам запропоновано місце. Час на відповідь минув.";
    case "class.cancelled":
      return "Тренування скасовано.";
    case "visit.charged":
      return "Заняття списано з абонемента.";
    case "visit.failed":
      return "Заняття не списано.";
    default:
      return "Нове сповіщення."; // a kind added by a newer server
  }
}

/** Minutes and seconds left until a moment, or null when it has passed. */
export function timeLeft(untilIso: string, now: number): string | null {
  const seconds = Math.ceil((new Date(untilIso).getTime() - now) / 1000);
  if (!Number.isFinite(seconds) || seconds <= 0) return null;
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}
