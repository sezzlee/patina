export const catalog = {
  slug: 'catalog',
  title: { en: 'Catalog', tr: 'Katalog' },
  operations: {
    listCatalogEntries: {
      en: {
        title: 'List catalog entries',
        description:
          'Lists application entries, including archives. Filter by kind to see agents or workflows.',
      },
      tr: {
        title: 'Katalog kayıtlarını listele',
        description:
          'Arşiv dahil uygulamanın kayıtlarını döndürür. Ajan ve iş akışlarını kind ile süzebilirsiniz.',
      },
    },
    validateCatalogDefinition: {
      en: {
        title: 'Validate a catalog definition',
        description:
          'Checks an agent or workflow and resolves gateway contracts. Returns issues with JSON Pointers or the completed body. Requires read access and stores nothing.',
      },
      tr: {
        title: 'Katalog tanımını doğrula',
        description:
          'Ajanı veya iş akışını denetler ve gateway sözleşmelerini tamamlar. Sorunları JSON Pointer konumlarıyla veya tamamlanmış gövdeyi döndürür. Okuma yetkisi yeterlidir ve kayıt oluşturmaz.',
      },
    },
    createCatalogEntry: {
      en: {
        title: 'Create a catalog entry',
        description:
          'Creates a name and publishes version 1 atomically. Retry with the same Idempotency-Key.',
      },
      tr: {
        title: 'Kayıt oluştur',
        description:
          'Adı ve ilk sürümü tek işlemde kaydeder. Yeniden denemede aynı Idempotency-Key değerini kullanın.',
      },
    },
    getCatalogEntry: {
      en: {
        title: 'Read a catalog entry',
        description: 'Returns metadata. Use an exact version for execution.',
      },
      tr: {
        title: 'Kayıt getir',
        description: 'Üst veriyi döndürür. Çalıştırırken sürüm numarası verin.',
      },
    },
    archiveCatalogEntry: {
      en: {
        title: 'Archive a catalog entry',
        description:
          'Prevents new pins and publication. Existing pins and version history remain readable.',
      },
      tr: {
        title: 'Kaydı arşivle',
        description:
          'Yeni kullanımı ve yayını engeller. Eski işler ve sürüm geçmişi korunur.',
      },
    },
    listCatalogVersions: {
      en: {
        title: 'List versions',
        description:
          'Returns immutable definitions in descending version order.',
      },
      tr: {
        title: 'Sürümleri listele',
        description: 'Sabit tanımları en yeni sürümden başlayarak döndürür.',
      },
    },
    publishCatalogVersion: {
      en: {
        title: 'Publish a version',
        description:
          'Publishes a complete definition. Set expectedLatestVersion to detect concurrent changes.',
      },
      tr: {
        title: 'Sürüm yayımla',
        description:
          'Tam tanımı yayımlar. Eşzamanlı değişiklikleri algılamak için expectedLatestVersion verin.',
      },
    },
    rollbackCatalogWorkflow: {
      en: {
        title: 'Roll back a workflow',
        description:
          'Republishes an earlier version of the same workflow after checking its digest, the latest version and current dependencies. Returns the new version and its receipt.',
      },
      tr: {
        title: 'İş akışını önceki sürüme döndür',
        description:
          'Kaynak sürümün özetini, son sürümü ve güncel bağımlılıkları denetler. Aynı iş akışının önceki tanımını yeniden yayımlar ve yeni sürümle birlikte yayın kaydını döndürür.',
      },
    },
    getCatalogVersion: {
      en: {
        title: 'Read a version',
        description:
          'Returns the exact body, publisher and digest for this version.',
      },
      tr: {
        title: 'Sürüm getir',
        description:
          'Sürümün gövdesini, yayımlayan tarafı ve özetini döndürür.',
      },
    },
  },
};

export const profile = {
  slug: 'profile',
  title: {
    en: 'Profile',
    tr: 'Profil',
  },
  operations: {
    listProfiles: {
      en: {
        title: 'List profiles',
        description: 'Returns the profiles available to the application.',
      },
      tr: {
        title: 'Profilleri listele',
        description: 'Uygulamanın kullanabileceği profilleri döndürür.',
      },
    },
  },
};
