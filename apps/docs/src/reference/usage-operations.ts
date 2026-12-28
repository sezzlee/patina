export const usageAndSettlement = {
  slug: 'usage-and-settlement',
  title: {
    en: 'Usage and settlement',
    tr: 'Kullanım ve settlement',
  },
  operations: {
    reportUsage: {
      en: {
        title: 'Report usage',
        description:
          'Records the service, unit, quantity and cost in US dollars. Returns 201 for new usage or 200 for previously recorded usage.',
      },
      tr: {
        title: 'Kullanımı bildir',
        description:
          'Hizmeti, birimi, miktarı ve ABD doları cinsinden maliyeti kaydeder. Yeni kayıt için 201, önceden kaydedilmiş kullanım için 200 döner.',
      },
    },

    listSettlements: {
      en: {
        title: 'List settlements',
        description:
          'Returns a page of settlements, whether more records exist and the cursor for the next page.',
      },
      tr: {
        title: "Settlement'ları listele",
        description:
          "Settlement'ları sayfa sayfa döndürür. Yanıtta başka kayıt olup olmadığı ve sonraki sayfanın imleci yer alır.",
      },
    },
    getSettlementSnapshot: {
      en: {
        title: 'Get a settlement snapshot',
        description:
          'Returns one page of a settlement snapshot with the stream cursor and next page cursor.',
      },
      tr: {
        title: 'Settlement anlık görüntüsünü al',
        description:
          'Settlement anlık görüntüsünden bir sayfa ile birlikte akış imlecini ve sonraki sayfanın imlecini döndürür.',
      },
    },
  },
};
