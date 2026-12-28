export const skills = {
  slug: 'skills',
  title: {
    en: 'Skills',
    tr: "Skill'ler",
  },
  operations: {
    listSkills: {
      en: {
        title: 'List skills',
        description:
          'Lists the skills in the collection with their names, default versions and latest versions.',
      },
      tr: {
        title: "Skill'leri listele",
        description:
          "Koleksiyondaki skill'lerin adlarını, varsayılan sürümlerini ve son sürümlerini listeler.",
      },
    },
    uploadSkill: {
      en: {
        title: 'Upload a skill',
        description:
          'Uploads a ZIP package of up to 8 MiB. The default version changes only if makeDefault is true.',
      },
      tr: {
        title: 'Skill yükle',
        description:
          'En fazla 8 MiB boyutunda bir ZIP paketi yükler. Varsayılan sürüm yalnızca makeDefault değeri true ise değişir.',
      },
    },
    importSkill: {
      en: {
        title: 'Import a skill',
        description:
          'Imports a skill from the specified source. Returns version details and whether a new version was created.',
      },
      tr: {
        title: 'Skill içe aktar',
        description:
          'Belirtilen kaynaktan bir skill içe aktarır. Yanıtta sürüm bilgileri ve yeni bir sürüm oluşturulup oluşturulmadığı yer alır.',
      },
    },
    importSkillLock: {
      en: {
        title: 'Import skills from a lock file',
        description:
          'Returns one result per entry in skills-lock.json in file order. The limits are 256 KiB and 64 skills.',
      },
      tr: {
        title: "Skill'leri kilit dosyasından içe aktar",
        description:
          'skills-lock.json içindeki her girdi için dosya sırasına göre bir sonuç döndürür. Dosya en fazla 256 KiB boyutunda olabilir ve en fazla 64 skill içerebilir.',
      },
    },
    deleteSkill: {
      en: {
        title: 'Delete a skill',
        description:
          'Deletes the specified skill. Returns 409 if an unfinished run uses it.',
      },
      tr: {
        title: "Skill'i sil",
        description:
          "Belirtilen skill'i siler. Henüz tamamlanmamış bir run bu skill'i kullanıyorsa 409 döner.",
      },
    },
    setSkillDefault: {
      en: {
        title: 'Set the default skill version',
        description:
          'Sets the specified version as the default. A null version clears the default.',
      },
      tr: {
        title: 'Varsayılan skill sürümünü ayarla',
        description:
          'Belirtilen sürümü varsayılan olarak ayarlar. Sürüm değeri null ise varsayılanı kaldırır.',
      },
    },
    syncSkill: {
      en: {
        title: 'Sync a skill',
        description:
          'Syncs the skill with its GitHub source. Returns 409 if the latest version lacks a GitHub source or changes during the sync.',
      },
      tr: {
        title: "Skill'i eşitle",
        description:
          "Skill'i GitHub kaynağıyla eşitler. Son sürümün GitHub kaynağı yoksa veya sürüm eşitleme sırasında değişirse 409 döner.",
      },
    },
    listSkillVersions: {
      en: {
        title: 'List skill versions',
        description:
          'Lists versions of the specified skill in descending order.',
      },
      tr: {
        title: "Skill'in sürümlerini listele",
        description:
          "Belirtilen skill'in sürümlerini sürüm numarasına göre büyükten küçüğe sıralar.",
      },
    },
  },
};
