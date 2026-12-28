export const runsAndStreaming = {
  slug: 'runs-and-streaming',
  title: {
    en: 'Runs and streaming',
    tr: 'Run ve akış',
  },
  operations: {
    submitRun: {
      en: {
        title: 'Start a run',
        description:
          'Submits a run to a session. Returns 200 if the run finishes within the wait period or 202 if the submission is accepted or replayed.',
      },
      tr: {
        title: 'Run başlat',
        description:
          'Oturuma bir run isteği gönderir. Run bekleme süresi içinde tamamlanırsa 200, istek kabul edilirse veya önceki istek yinelenirse 202 döner.',
      },
    },
    getRun: {
      en: {
        title: 'Get a run',
        description:
          'Returns the current state, usage and session ID of the run.',
      },
      tr: {
        title: "Run'ı getir",
        description:
          "Run'ın güncel durumunu, kullanım bilgilerini ve oturum kimliğini döndürür.",
      },
    },
    listExecutionRoots: {
      en: {
        title: 'List execution roots by variant',
        description:
          'Lists up to 100 root run and workflow IDs for the current actor. Pass nextAfter as after to read the next page.',
      },
      tr: {
        title: 'Deney etiketine göre kökleri listele',
        description:
          'Kullanıcının en çok 100 kök çalıştırma ve iş akışı kimliğini döndürür. Sonraki sayfa için nextAfter değerini after olarak gönderin.',
      },
    },
    getExecutionTree: {
      en: {
        title: 'Get an execution tree',
        description:
          'Returns the policy, variant, request usage and tool fingerprints for one root and its descendants. Prompts and tool payloads are omitted.',
      },
      tr: {
        title: 'Yürütme ağacını getir',
        description:
          'Bir kökün ve alt görevlerinin yürütme politikasını, deney etiketini, çağrı başına kullanımını ve araç özetlerini döndürür. İstemler ve araç girdileri ile çıktıları yer almaz.',
      },
    },
    listExecutionPlans: {
      en: {
        title: 'List execution plans',
        description:
          'Find plans across an execution, ordered by plan ID. Pass nextAfter as after for another page.',
      },
      tr: {
        title: 'Yürütme planlarını listele',
        description:
          'Yürütmedeki planları kimlik sırasıyla getirir. Devam etmek için nextAfter değerini after olarak gönderin.',
      },
    },
    getExecutionPlan: {
      en: {
        title: 'Get an execution plan',
        description:
          'Read the active revision with authored tasks, child attempts and available capacity.',
      },
      tr: {
        title: 'Yürütme planını getir',
        description:
          'Etkin revizyonu görev metinleri, alt görev denemeleri ve kalan kapasiteyle getirir.',
      },
    },
    publishPlan: {
      en: {
        title: 'Publish an approved plan',
        description:
          'Create a workflow version from a reviewed mapping. Use the same idempotency key to recover the original result after a lost response.',
      },
      tr: {
        title: 'Onaylanan planı yayımla',
        description:
          'İncelenen eşlemeden bir iş akışı sürümü oluşturur. Yanıt kaybolursa ilk sonucu almak için aynı işlem anahtarını kullanın.',
      },
    },
    getPlanPublication: {
      en: {
        title: 'Read a plan publication receipt',
        description:
          'Retrieve the approved workflow identity and digests in the original application, tenant and actor scope, even after the execution expires.',
      },
      tr: {
        title: 'Plan yayın kaydını getir',
        description:
          'Yürütme silindikten sonra bile ilk uygulama, kiracı ve aktör kapsamında onaylanan iş akışı kimliğini ve özetlerini getirir.',
      },
    },
    previewPlanPublication: {
      en: {
        title: 'Preview a workflow from a successful plan',
        description:
          'Send the final revision to discover slots. Add a destination and replacement templates to review a candidate without publishing.',
      },
      tr: {
        title: 'Başarılı bir plandan iş akışı önizle',
        description:
          'Alanları görmek için son revizyonu gönderin. Yayımlamadan önce adayı incelemek için hedefi ve yeni şablonları ekleyin.',
      },
    },
    listPlanRevisions: {
      en: {
        title: 'List plan revisions',
        description:
          'Read revision summaries in order. Pass nextAfter as after for another page.',
      },
      tr: {
        title: 'Plan revizyonlarını listele',
        description:
          'Revizyon özetlerini sırayla getirir. Devam etmek için nextAfter değerini after olarak gönderin.',
      },
    },
    getPlanRevision: {
      en: {
        title: 'Get a plan revision',
        description:
          'Inspect the stages and task text saved in a specific revision, including any frozen stages.',
      },
      tr: {
        title: 'Plan revizyonunu getir',
        description:
          'Belirli bir revizyondaki aşamaları ve görev metinlerini, sabitlenmiş aşamalar dahil getirir.',
      },
    },
    getExecutionResources: {
      en: {
        title: 'Get execution resources',
        description:
          'Returns measured spend, counters and clocks for the root and the node selected with nodeId.',
      },
      tr: {
        title: 'Yürütme kaynaklarını getir',
        description:
          'Kök ve nodeId ile seçilen düğüm için ölçülen harcamayı, sayaçları ve süreleri döndürür.',
      },
    },
    resumeExecution: {
      en: {
        title: 'Resume a waiting execution',
        description:
          'Raises the USD ceiling or adds model calls once per idempotency key. When spend meets or exceeds the new ceiling, waitingOnUsd is true.',
      },
      tr: {
        title: 'Bekleyen yürütmeyi sürdür',
        description:
          'Her işlem anahtarı için USD sınırını veya model çağrısı sayısını bir kez artırır. Harcama yeni sınıra eşit veya daha yüksekse waitingOnUsd true döner.',
      },
    },
    streamRunEvents: {
      en: {
        title: 'Stream run events',
        description:
          'Streams run events as text/event-stream. When resuming the stream, after takes precedence over Last-Event-ID.',
      },
      tr: {
        title: 'Run olay akışını izle',
        description:
          "Run'ın olay akışını text/event-stream biçiminde döndürür. Akışa devam ederken after parametresi Last-Event-ID başlığından önceliklidir.",
      },
    },
    streamRunUi: {
      en: {
        title: 'Stream UI messages',
        description:
          'Streams AI SDK UI messages for the run as text/event-stream.',
      },
      tr: {
        title: 'Arayüz mesajlarını izle',
        description:
          "Run'a ait AI SDK arayüz mesajlarını text/event-stream biçiminde aktarır.",
      },
    },
    sendRunMessage: {
      en: {
        title: 'Send a run instruction',
        description:
          'Queues user text for the next new model request of a standalone Patina run. Send nonblank text without NUL (8192 UTF-8 bytes maximum). Returns a receipt with 202, or 200 for the same key and text while open. Track message.queued and message.applied in the run event stream.',
      },
      tr: {
        title: "Run'a ek talimat gönder",
        description:
          "Bağımsız bir Patina run'ının bir sonraki yeni model isteğine kullanıcı metni ekler. Metin boş olamaz, NUL içeremez ve UTF-8 olarak 8192 baytı aşamaz. Makbuz ilk istekte 202, kabul sürerken aynı anahtar ve metinle tekrarda 200 ile döner. Akışta message.queued ve message.applied olaylarını izleyin.",
      },
    },
    getRunInput: {
      en: {
        title: 'Read a run input',
        description:
          'Read a question, write approval or MCP request and its recorded answer. Treat forms and URLs as untrusted content.',
      },
      tr: {
        title: 'Run girdisini oku',
        description:
          'Soruyu, yazma onayını veya MCP isteğini ve kayıtlı yanıtını okur. Formları ve adresleri güvenilmeyen içerik olarak ele alın.',
      },
    },
    answerRunInput: {
      en: {
        title: 'Answer a run input',
        description:
          'Record an answer for a run or workflow step. Repeating the same answer returns its original receipt.',
      },
      tr: {
        title: 'Run girdisini yanıtla',
        description:
          'Run veya workflow adımı için yanıtı kaydeder. Aynı yanıt tekrarlanırsa ilk makbuz döner.',
      },
    },
    cancelRun: {
      en: {
        title: 'Cancel a run',
        description:
          'Requests cancellation of the run. Returns 202 with the run details when accepted.',
      },
      tr: {
        title: "Run'ı iptal et",
        description:
          "Run'ın iptalini ister. İstek kabul edildiğinde 202 ile birlikte run bilgileri döner.",
      },
    },
    resumeRun: {
      en: {
        title: 'Resume a USD or model call wait',
        description:
          'Resumes `usd` and `model_calls` waits with extraUsd or extraModelCalls. Only an operator can retry a provider wait. The application receives `409 conflict` for those waits. Repeating the same Idempotency-Key returns the original result.',
      },
      tr: {
        title: "USD veya model çağrısı sınırında bekleyen run'ı sürdür",
        description:
          "`usd` ve `model_calls` nedeniyle bekleyen run için ek hak tanır ve run'ı sürdürür. Sağlayıcı sınırında yalnızca operatör yeniden deneyebilir. Uygulama bu durumda `409 conflict` alır. Aynı Idempotency-Key tekrarlanırsa ilk sonuç döner.",
      },
    },
    getRunByIdempotencyKey: {
      en: {
        title: 'Find a run by idempotency key',
        description:
          'Returns the current state of the run matching the Idempotency-Key header in the specified session.',
      },
      tr: {
        title: "Idempotency key ile run'ı bul",
        description:
          "Belirtilen oturumda Idempotency-Key başlığıyla eşleşen run'ın güncel durumunu döndürür.",
      },
    },
    reconcileRunSubmission: {
      en: {
        title: 'Check a run submission',
        description:
          'Checks a submission against the session ID, idempotency key and request digest. The result is accepted, absent, conflict or unresolved.',
      },
      tr: {
        title: 'Run isteğini kontrol et',
        description:
          'Oturum kimliği, idempotency key ve istek özetiyle run isteğini kontrol eder. Sonuç accepted, absent, conflict veya unresolved olabilir.',
      },
    },
  },
};
