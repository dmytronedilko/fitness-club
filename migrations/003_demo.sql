INSERT INTO members(id,login,password_hash,role) VALUES
  ('ana','anna','6270c2347b1209adefd78f04f8d34b43:7eff7d2ad76749c4d7833263cb8f9d9dcc196349fc8d65a2cc9ace7f1c22e086','user'),
  ('max','max','c7bcf9d3fd4d05d615413062edac3c18:04a91a85df0542dae1003ea12e09487c9ad082fd1c6d2d52f76a7215b86ab6d5','user'),
  ('ira','ira','f95c209224a94701533ba1f825c2152e:e8a6b7a66d8489eb39326b4d6ccfc9df73b0418c18b55aec6d81aa7b0dc29fb1','user'),
  ('oleg','oleg','02ed9d68b68aa0e0e18fffdfe9449fcf:a7dfc53897fb75731221ff12e9f729bda9bbeabf48eb64ec3c648fee1b004789','user'),
  ('coach','trainer','175983791252a3d921fe3de3577d6f3a:86e235836c26ecf471f1eca28314f9c90dac4ffda57ee06da2b94cbaabfcf6b5','staff');
INSERT INTO clubs VALUES ('kyiv','Europe/Kyiv','Рух · Київ'),('lab','Europe/Kyiv','Навчальний зал');
INSERT INTO club_load VALUES ('kyiv',3,0),('lab',1,0);
INSERT INTO membership
SELECT id,20,current_date+365 FROM members;
INSERT INTO gym_class
  (id,club_id,trainer_id,title,starts_at,duration_min,capacity,price_minor,currency)
VALUES ('strength','kyiv','coach','Силове тренування',date_trunc('day',now())+interval '1 day 15 hours',50,2,25000,'UAH'),
       ('mobility','kyiv','coach','Мобільність',date_trunc('day',now())+interval '2 days 8 hours',45,8,20000,'UAH'),
       ('cycle','kyiv','coach','Сайкл',date_trunc('day',now())+interval '3 days 16 hours',55,10,27000,'UAH'),
       ('lab-seat','lab','coach','Перевірка черги',date_trunc('day',now())+interval '7 days',45,1,0,'UAH');
