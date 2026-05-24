require('dotenv').config();
const amqp = require('amqplib');
const nodemailer = require('nodemailer');
const { Pool } = require('pg');

const pool = new Pool({
  user: process.env.PGUSER,
  password: process.env.PGPASSWORD,
  database: process.env.PGDATABASE,
  host: process.env.PGHOST,
  port: process.env.PGPORT,
});

const RABBITMQ_URL = `amqp://${process.env.RABBITMQ_USER}:${process.env.RABBITMQ_PASSWORD}@${process.env.RABBITMQ_HOST}:${process.env.RABBITMQ_PORT}`;
const QUEUE_NAME = 'application_notifications';

const transporter = nodemailer.createTransport({
  host: process.env.MAIL_HOST,
  port: parseInt(process.env.MAIL_PORT, 10),
  secure: false,
  auth: {
    user: process.env.MAIL_USER,
    pass: process.env.MAIL_PASSWORD,
  },
});

const processApplication = async (applicationId) => {
  const result = await pool.query(
    `SELECT
       a.id,
       a.applied_at,
       u_applicant.name   AS applicant_name,
       u_applicant.email  AS applicant_email,
       j.title            AS job_title,
       u_owner.name       AS owner_name,
       u_owner.email      AS owner_email
     FROM applications  a
     JOIN users         u_applicant ON a.user_id   = u_applicant.id
     JOIN jobs          j           ON a.job_id    = j.id
     JOIN companies     c           ON j.company_id = c.id
     JOIN users         u_owner     ON c.user_id   = u_owner.id
     WHERE a.id = $1`,
    [applicationId]
  );

  if (result.rows.length === 0) {
    console.log(`⚠️  Application ${applicationId} tidak ditemukan di database`);
    return;
  }

  const app = result.rows[0];

  await transporter.sendMail({
    from: `"OpenJob Notification" <${process.env.MAIL_USER}>`,
    to: app.owner_email,
    subject: `[OpenJob] Lamaran Baru untuk Posisi ${app.job_title}`,
    html: `
      <div style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto; padding: 20px;">
        <h2 style="color: #2563eb; border-bottom: 2px solid #2563eb; padding-bottom: 10px;">
          Ada Lamaran Baru! 🎉
        </h2>

        <p>Halo <strong>${app.owner_name}</strong>,</p>
        <p>
          Seorang kandidat baru telah melamar untuk posisi
          <strong>${app.job_title}</strong>.
        </p>

        <div style="background:#f8fafc; border-radius:8px; padding:20px; margin:20px 0;">
          <h3 style="margin-top:0; color:#334155;">Detail Pelamar:</h3>
          <table style="width:100%; border-collapse:collapse;">
            <tr style="border-bottom:1px solid #e2e8f0;">
              <td style="padding:8px 0; font-weight:bold; width:160px;">Nama Pelamar</td>
              <td style="padding:8px 0;">: ${app.applicant_name}</td>
            </tr>
            <tr style="border-bottom:1px solid #e2e8f0; background:#f1f5f9;">
              <td style="padding:8px 0; font-weight:bold;">Email Pelamar</td>
              <td style="padding:8px 0;">: ${app.applicant_email}</td>
            </tr>
            <tr style="border-bottom:1px solid #e2e8f0;">
              <td style="padding:8px 0; font-weight:bold;">Tanggal Lamaran</td>
              <td style="padding:8px 0;">: ${new Date(app.applied_at).toLocaleString('id-ID')}</td>
            </tr>
            <tr style="background:#f1f5f9;">
              <td style="padding:8px 0; font-weight:bold;">Posisi</td>
              <td style="padding:8px 0;">: ${app.job_title}</td>
            </tr>
          </table>
        </div>

        <p>Silakan login ke OpenJob untuk meninjau dan memproses lamaran ini.</p>

        <hr style="border:1px solid #e2e8f0; margin:20px 0;" />
        <p style="color:#94a3b8; font-size:12px;">
          Email ini dikirim otomatis oleh sistem OpenJob. Mohon tidak membalas email ini.
        </p>
      </div>
    `,
  });

  console.log(`✅ Email terkirim ke: ${app.owner_email}`);
  console.log(`   Job: ${app.job_title}`);
  console.log(`   Pelamar: ${app.applicant_name} (${app.applicant_email})`);
};

const startConsumer = async () => {
  try {
    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();
    await channel.assertQueue(QUEUE_NAME, { durable: true });
    channel.prefetch(1);

    console.log(`Consumer siap!`);
    console.log(`Menunggu pesan di queue: "${QUEUE_NAME}"`);
    console.log(`RabbitMQ: ${process.env.RABBITMQ_HOST}:${process.env.RABBITMQ_PORT}`);

    channel.consume(QUEUE_NAME, async (msg) => {
      if (!msg) return;

      try {
        const payload = JSON.parse(msg.content.toString());
        console.log(`\n📨 Pesan diterima:`, payload);

        await processApplication(payload.application_id);

        channel.ack(msg);
      } catch (err) {
        console.error('❌ Error memproses pesan:', err.message);
        channel.nack(msg, false, false);
      }
    });

    connection.on('close', () => {
      console.error('\nRabbitMQ connection closed. Reconnecting in 5s...');
      setTimeout(startConsumer, 5000);
    });

  } catch (err) {
    console.error('❌ Gagal connect ke RabbitMQ:', err.message);
    console.log('Retry dalam 5 detik...');
    setTimeout(startConsumer, 5000);
  }
};

startConsumer();