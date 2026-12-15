CREATE TABLE public.bookings (
  booking_id text PRIMARY KEY,
  status text NOT NULL,
  version integer NOT NULL
);

CREATE PUBLICATION booking_lab_pub FOR TABLE public.bookings;

INSERT INTO public.bookings (booking_id, status, version)
VALUES ('CDC-100', 'CREATED', 1);
