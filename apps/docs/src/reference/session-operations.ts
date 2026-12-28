export const sessions = {
  slug: 'sessions',
  title: {
    en: 'Sessions',
    tr: 'Oturum',
  },
  operations: {
    createSession: {
      en: {
        title: 'Create a session',
        description:
          'Pins an inline agent or an exact catalog version, including its profile revision and callable workflows.',
      },
      tr: {
        title: 'Oturum oluştur',
        description:
          'Anlık ajanı veya belirtilen katalog sürümünü profil revizyonu ve çağrılabilir iş akışlarıyla oturuma sabitler.',
      },
    },
    deleteSession: {
      en: {
        title: 'Delete a session',
        description:
          'Requests session deletion. Returns 204 if the request is accepted or the session does not exist.',
      },
      tr: {
        title: 'Oturumu sil',
        description:
          'Oturumun silinmesini ister. İstek kabul edilirse veya oturum yoksa 204 döner.',
      },
    },
    getSessionDeletionReceipt: {
      en: {
        title: 'Get a session deletion receipt',
        description:
          'Returns the session deletion receipt. The status is blocked if deletion was blocked or removed if the session was deleted.',
      },
      tr: {
        title: 'Oturumun silme kaydını al',
        description:
          'Oturumun silme kaydını döndürür. Silme işlemi engellendiyse durum blocked, oturum silindiyse removed olur.',
      },
    },
  },
};

export const files = {
  slug: 'files',
  title: {
    en: 'Files',
    tr: 'Dosyalar',
  },
  operations: {
    listSessionFiles: {
      en: {
        title: 'List session files',
        description:
          'Returns the paths, sizes, sources and SHA-256 digests of the files in a session.',
      },
      tr: {
        title: 'Oturum dosyalarını listele',
        description:
          'Oturumdaki dosyaların yollarını, boyutlarını, kaynaklarını ve SHA-256 özetlerini döndürür.',
      },
    },
    putSessionFile: {
      en: {
        title: 'Upload a session file',
        description:
          'Uploads a non-empty file of up to 16 MiB to the specified path. The @results and @skills roots are reserved. If another write or deletion changes the path during upload, the request returns 409. Check the current file before retrying.',
      },
      tr: {
        title: 'Oturuma dosya yükle',
        description:
          'Belirtilen yola boş olmayan, en fazla 16 MiB boyutunda bir dosya yükler. @results ve @skills kök dizinleri ayrılmıştır. Yükleme sırasında aynı yola başka bir dosya yazılırsa veya dosya silinirse 409 döner. Yeniden denemeden önce güncel dosyayı denetleyin.',
      },
    },
    downloadSessionFile: {
      en: {
        title: 'Download a session file',
        description:
          'Returns the file as application/octet-stream after verifying its SHA-256 digest. If the file is replaced or deleted during download, the request returns 404.',
      },
      tr: {
        title: 'Oturum dosyasını indir',
        description:
          'SHA-256 özetini doğruladıktan sonra dosyayı application/octet-stream biçiminde döndürür. İndirme sırasında dosya değişirse veya silinirse 404 döner.',
      },
    },
    deleteSessionFile: {
      en: {
        title: 'Delete a session file',
        description:
          'Deletes the session file at the specified path and returns 204.',
      },
      tr: {
        title: 'Oturum dosyasını sil',
        description:
          'Belirtilen yoldaki oturum dosyasını siler ve 204 döndürür.',
      },
    },
  },
};
