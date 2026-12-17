-- Demo data: two visitors and one trainer (the teacher's check needs them), clubs, a schedule,
-- and for every visitor both counters of the membership (ADR 0001).
-- Demo logins: visitor1 / visitor-pass, visitor2 / visitor-pass, trainer1 / trainer-pass.
-- Password hashes are Argon2id. Experiments without protection use separate data.

INSERT INTO club (id, name, tz) VALUES
  ('club-center', 'FitClub Центр', 'Europe/Kyiv'),
  ('club-saltivka', 'FitClub Салтівка', 'Europe/Kyiv');

INSERT INTO app_user (id, login, name, password_hash, role) VALUES
  ('u-visitor1', 'visitor1', 'Олена Коваль', '$argon2id$v=19$m=65536,t=3,p=4$1y18ohR1HOvmPrENjwI3aw$qo4iC5W2TlGe5HSG6jZCH5I8o0N3NTpwiaNxNekzdGM', 'user'),
  ('u-visitor2', 'visitor2', 'Андрій Мельник', '$argon2id$v=19$m=65536,t=3,p=4$zIfBSVVkG1I9TFSzQ8AE1Q$OFTUgi2/KiQbF4MB8KR0V2tGqxLkJp0FCVTdtuWpraM', 'user'),
  ('u-trainer1', 'trainer1', 'Оксана Бондар', '$argon2id$v=19$m=65536,t=3,p=4$4GhkZVM0kNMt6tT0FIc88w$z/DXBR0R2GlMnx03HE8Tdb42jr38PoqfT3H64GRc3sA', 'staff');

-- Start times are relative to the moment the database is created, so the schedule is in the future.
INSERT INTO gym_class (id, club_id, trainer_id, title, starts_at, duration_min, capacity, price_kopecks) VALUES
  ('class-yoga',     'club-center',   'u-trainer1', 'Йога',               now() + interval '30 days', 60, 1000, 25000),
  ('class-one',      'club-center',   'u-trainer1', 'Персональна розтяжка', now() + interval '31 days', 45,    1, 40000),
  ('class-crossfit', 'club-saltivka', 'u-trainer1', 'Кросфіт',            now() + interval '32 days', 90,   12, 30000);

INSERT INTO membership (member_id, class_credits, valid_until)
SELECT id, 12, (now() AT TIME ZONE 'Europe/Kyiv')::date + 365 FROM app_user WHERE role = 'user';

INSERT INTO club_pass (member_id, entries_left)
SELECT id, 30 FROM app_user WHERE role = 'user';
