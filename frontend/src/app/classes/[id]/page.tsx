export default async function ClassPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return (
    <>
      <h1>Тренування {id}</h1>
      <p className="muted">Тут будуть деталі тренування, запис або місце в черзі.</p>
    </>
  );
}
