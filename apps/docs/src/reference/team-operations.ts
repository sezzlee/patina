export const teams = {
  slug: 'teams',
  title: { en: 'Teams', tr: 'Ekipler' },
  operations: {
    createTeam: {
      en: {
        title: 'Create a team',
        description:
          'Pins an agent session for each member under the requesting actor. Limits apply to each new root job.',
      },
      tr: {
        title: 'Ekip kur',
        description:
          'Her üye için isteği yapan kullanıcıya ait bir ajan oturumu sabitler. Sınırlar her kök işe ayrı uygulanır.',
      },
    },
    getTeam: {
      en: {
        title: 'Read a team',
        description:
          'Returns member sessions, permissions, active runs with pending inputs and the latest 64 tasks and 64 shares.',
      },
      tr: {
        title: 'Ekibi getir',
        description:
          'Üye oturumlarını, izinleri, etkin run’ları, bekleyen girdileri, son 64 görevi ve son 64 paylaşımı döndürür.',
      },
    },
    publishTeamShare: {
      en: {
        title: 'Share a finding or file',
        description:
          'Supply a source session and either a finding or a persisted file path. Returns the share ID.',
      },
      tr: {
        title: 'Bulgu veya dosya paylaş',
        description:
          'Kaynak oturumla birlikte bir bulgu ya da kayıtlı dosya yolu gönderin. Paylaşım kimliğini döndürür.',
      },
    },
    getTeamShare: {
      en: {
        title: 'Read a team share',
        description:
          'Returns the full finding or current file metadata by share ID. A revoked or replaced share returns 404.',
      },
      tr: {
        title: 'Ekip paylaşımını oku',
        description:
          'Paylaşım kimliğiyle bulgunun tamamını veya güncel dosya bilgilerini verir. Erişim kaldırılmışsa veya dosya değişmişse 404 döner.',
      },
    },
    downloadTeamFile: {
      en: {
        title: 'Read a shared file',
        description:
          'Checks the grant and file version again. A revoked or replaced file returns 404.',
      },
      tr: {
        title: 'Paylaşılan dosyayı oku',
        description:
          'İzni ve dosya sürümünü yeniden denetler. İzin kaldırılmışsa veya dosya değişmişse 404 döner.',
      },
    },
    revokeTeamMember: {
      en: {
        title: 'Revoke member access',
        description:
          'Stops new turns and messages, cancels active work and removes shares from this source. Session history remains.',
      },
      tr: {
        title: 'Üye erişimini kaldır',
        description:
          'Yeni turları ve mesajları engeller, etkin işi iptal eder ve bu kaynağın paylaşımlarını siler. Oturum geçmişi kalır.',
      },
    },
  },
};
