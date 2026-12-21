import type { Language } from '../lib/i18n.ts';

export const baseUrl = {
  en: 'https://<your-router-host>',
  tr: 'https://<router-adresiniz>',
};

export const keys = {
  applicationKey: {
    en: { title: 'Application key', description: 'Application API key.' },
    tr: {
      title: 'Uygulama anahtarı',
      description: 'Uygulamanın API anahtarı.',
    },
  },
  allocationKey: {
    en: {
      title: 'Allocation key',
      description: 'Workspace allocation bearer key (air_allocation_).',
    },
    tr: {
      title: 'Allocation anahtarı',
      description:
        'Çalışma alanının allocation için kullandığı bearer anahtarı (air_allocation_).',
    },
  },
  accountingKey: {
    en: {
      title: 'Accounting key',
      description: 'Workspace accounting bearer key (air_accounting_).',
    },
    tr: {
      title: 'Accounting anahtarı',
      description:
        'Çalışma alanının accounting için kullandığı bearer anahtarı (air_accounting_).',
    },
  },
};

interface Group {
  slug: string;
  title: Record<Language, string>;
  operations: Record<
    string,
    Record<Language, { title: string; description: string }>
  >;
}

export const groups: Group[] = [
  {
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
  },
  {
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
          description:
            'Üst veriyi döndürür. Çalıştırırken sürüm numarası verin.',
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
  },
  {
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
  },
  {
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
  },
  {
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
            'Returns the reservation, remaining amounts, clocks and allocations of a root-ledger execution, or of one node with nodeId. Pass nextAfter as after to read the next page of allocations.',
        },
        tr: {
          title: 'Yürütme kaynaklarını getir',
          description:
            'Kök defterli bir yürütmenin rezervasyonunu, kalan miktarlarını, saatlerini ve paylarını döndürür. nodeId ile tek bir düğüm seçilir. Sonraki pay sayfası için nextAfter değerini after olarak gönderin.',
        },
      },
      resumeExecution: {
        en: {
          title: 'Resume a waiting execution',
          description:
            'Adds credit or model calls to a root-ledger execution that is waiting at its limit. Additional credit first pays off any overshoot; if nothing is left to spend, the execution keeps waiting and the response says so. Only an operator can retry a provider wait. Repeating the same Idempotency-Key returns the original result.',
        },
        tr: {
          title: 'Bekleyen yürütmeyi sürdür',
          description:
            'Sınırında bekleyen kök defterli bir yürütmeye kredi veya model çağrısı ekler. Eklenen kredi önce aşımı kapatır; harcanacak bir şey kalmazsa yürütme beklemeye devam eder ve yanıt bunu belirtir. Sağlayıcı sınırında yalnızca operatör yeniden deneyebilir. Aynı Idempotency-Key tekrarlanırsa ilk sonuç döner.',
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
          title: 'Resume a credit or model call wait',
          description:
            'Resumes `credit` and `model_calls` waits with additional allowances. Only an operator can retry a provider wait. The application receives `409 conflict` for those waits. Repeating the same Idempotency-Key returns the original result.',
        },
        tr: {
          title: "Kredi veya model çağrısı sınırında bekleyen run'ı sürdür",
          description:
            "`credit` ve `model_calls` nedeniyle bekleyen run için ek hak tanır ve run'ı sürdürür. Sağlayıcı sınırında yalnızca operatör yeniden deneyebilir. Uygulama bu durumda `409 conflict` alır. Aynı Idempotency-Key tekrarlanırsa ilk sonuç döner.",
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
  },
  {
    slug: 'workflows',
    title: {
      en: 'Workflows',
      tr: "Workflow'lar",
    },
    operations: {
      submitWorkflow: {
        en: {
          title: 'Start a workflow',
          description:
            'Submits a workflow definition with its input, limits and deadline. Returns 202 when the workflow is accepted or an earlier submission with the same idempotency key is replayed.',
        },
        tr: {
          title: "Workflow'u başlat",
          description:
            'Workflow tanımını girdisi, sınırları ve son süresiyle gönderir. Workflow kabul edilirse ya da aynı idempotency key ile önceki istek yinelenirse 202 döner.',
        },
      },
      getWorkflowByIdempotencyKey: {
        en: {
          title: 'Find a workflow by idempotency key',
          description:
            'Returns the workflow submitted with the given idempotency key, so a client can recover after losing the submit response.',
        },
        tr: {
          title: "Idempotency key ile workflow'u bul",
          description:
            "Verilen idempotency key ile gönderilen workflow'u döndürür. İstemci gönderim yanıtını kaybettiğinde bununla devam eder.",
        },
      },
      getWorkflow: {
        en: {
          title: 'Get a workflow',
          description:
            'Returns the workflow status, its result or failure, invocation counts and usage.',
        },
        tr: {
          title: "Workflow'u getir",
          description:
            "Workflow'un durumunu, sonucunu ya da hatasını, çağrı sayılarını ve kullanımını döndürür.",
        },
      },
      listWorkflowEvents: {
        en: {
          title: 'List workflow events',
          description:
            'Returns workflow events in sequence order. Pass the last sequence you saw as after to read only newer events.',
        },
        tr: {
          title: 'Workflow olaylarını listele',
          description:
            'Workflow olaylarını sıra numarasına göre döndürür. Yalnızca yeni olayları okumak için gördüğünüz son sıra numarasını after ile verin.',
        },
      },
      listWorkflowInvocations: {
        en: {
          title: 'List workflow invocations',
          description:
            'Returns the agent runs and steps the workflow started, in the order they were started.',
        },
        tr: {
          title: 'Workflow çağrılarını listele',
          description:
            "Workflow'un başlattığı agent run'larını ve adımları başlatılma sırasıyla döndürür.",
        },
      },
      cancelWorkflow: {
        en: {
          title: 'Cancel a workflow',
          description:
            'Requests cancellation; running invocations stop. Returns the workflow, also when it had already finished.',
        },
        tr: {
          title: "Workflow'u iptal et",
          description:
            "İptal ister; süren çağrılar durur. Workflow zaten bitmiş olsa da workflow'u döndürür.",
        },
      },
      deleteWorkflow: {
        en: {
          title: 'Delete a workflow',
          description:
            'Deletes a finished workflow and its records. Returns 409 while the workflow is still running.',
        },
        tr: {
          title: "Workflow'u sil",
          description:
            "Bitmiş bir workflow'u ve kayıtlarını siler. Workflow sürerken 409 döner.",
        },
      },
    },
  },
  {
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
  },
  {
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
  },
  {
    slug: 'application-gateway',
    title: {
      en: 'Application gateway',
      tr: "Uygulama gateway'i",
    },
    operations: {
      getRouterJwks: {
        en: {
          title: 'Get public signing keys',
          description:
            'Returns the public signing keys of Patina as a JWKS. No security scheme is specified.',
        },
        tr: {
          title: 'Açık imza anahtarlarını al',
          description:
            'Patina’nın açık imza anahtarlarını JWKS biçiminde döndürür. Bu işlem için güvenlik şeması belirtilmemiştir.',
        },
      },
      getGatewayGrant: {
        en: {
          title: 'Get a gateway grant',
          description:
            'actor.getGatewayGrant(runId) returns the live grant without its token. Returns 404 not_found if the run has no live fenced grant.',
        },
        tr: {
          title: 'Gateway yetkisini al',
          description:
            "actor.getGatewayGrant(runId) run'ın geçerli gateway yetkisini döndürür. Yanıtta token yer almaz. Geçerli yetki yoksa 404 not_found döner.",
        },
      },
      rotateGatewayGrant: {
        en: {
          title: 'Rotate a gateway grant',
          description:
            'actor.rotateGatewayGrant(runId, body) returns the updated grant. A missing run returns 404 not_found. A stale version in expected returns 409 conflict.',
        },
        tr: {
          title: 'Gateway yetkisini yenile',
          description:
            "actor.rotateGatewayGrant(runId, body) run'ın yenilenen gateway yetkisini döndürür. Run bulunamazsa 404 not_found, expected alanındaki sürüm güncel değilse 409 conflict döner.",
        },
      },
    },
  },
  {
    slug: 'external-mcp',
    title: {
      en: 'External MCP',
      tr: 'Dış MCP',
    },
    operations: {
      listMcpConnections: {
        en: {
          title: 'List MCP connections',
          description:
            'Returns the end user’s MCP account connections, their status and scopes.',
        },
        tr: {
          title: 'MCP bağlantılarını listele',
          description:
            'Son kullanıcının MCP hesap bağlantılarını, durumlarını ve izin kapsamlarını döndürür.',
        },
      },
      connectMcpServer: {
        en: {
          title: 'Connect an MCP account',
          description:
            'Starts connecting the end user’s account on an external MCP server. Returns the connection ID, one-time authorization URL and expiration time.',
        },
        tr: {
          title: 'MCP hesabını bağla',
          description:
            'Son kullanıcının dış MCP sunucusundaki hesabı için bağlantı sürecini başlatır. Yanıtta bağlantı kimliği, tek kullanımlık yetkilendirme adresi ve son geçerlilik zamanı yer alır.',
        },
      },
      confirmMcpConnection: {
        en: {
          title: 'Confirm an MCP connection',
          description:
            'Activates the connection authorized by the end user with the confirmation sent to the return address. The confirmation expires after two minutes.',
        },
        tr: {
          title: 'MCP bağlantısını doğrula',
          description:
            'Son kullanıcının yetkilendirdiği bağlantıyı dönüş adresine gelen doğrulama koduyla etkinleştirir. Kod iki dakika geçerlidir.',
        },
      },
      disconnectMcpConnection: {
        en: {
          title: 'Disconnect an MCP account',
          description:
            'Removes the MCP connection and revokes its authorization.',
        },
        tr: {
          title: 'MCP bağlantısını kaldır',
          description:
            'MCP bağlantısını kaldırır ve bağlantıya verilen yetkiyi iptal eder.',
        },
      },
      listMcpConnectionTools: {
        en: {
          title: 'List MCP connection tools',
          description:
            'Reads the tools a run can access through this connection directly from the server. Returns the end user’s permission choice for each tool.',
        },
        tr: {
          title: 'MCP bağlantısındaki araçları listele',
          description:
            "Run'ın bu bağlantıyla erişebileceği araçları doğrudan sunucudan okur. Her araç için son kullanıcının izin tercihini döndürür.",
        },
      },
      setMcpToolPermission: {
        en: {
          title: 'Set an MCP tool permission',
          description:
            'Sets the end user’s permission choice for a tool. Read-only tools cannot use ask; for other tools, always_allow applies only to the current definition.',
        },
        tr: {
          title: 'MCP aracının iznini ayarla',
          description:
            'Son kullanıcının bir araç için izin tercihini ayarlar. Salt okunur araçlarda ask seçilemez; diğer araçlarda always_allow yalnızca aracın mevcut tanımı için geçerlidir.',
        },
      },
      listMcpServerPrompts: {
        en: {
          title: 'List MCP server prompts',
          description:
            'Reads the prompts offered by an external MCP server through the end user’s connection.',
        },
        tr: {
          title: 'MCP sunucusundaki istemleri listele',
          description:
            'Dış MCP sunucusunun sunduğu istemleri son kullanıcının bağlantısı üzerinden okur.',
        },
      },
    },
  },
  {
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
      getRunAccounting: {
        en: {
          title: 'Get run accounting',
          description:
            'Returns the run’s accounting status, revision and allocation revision.',
        },
        tr: {
          title: 'Run için accounting bilgilerini al',
          description:
            "Run'ın accounting durumunu, revizyonunu ve allocation revizyonunu döndürür.",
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
      publishAllocation: {
        en: {
          title: 'Publish an allocation',
          description:
            'Publishes the workspace allocation policy. Accepts either accountingKey or allocationKey.',
        },
        tr: {
          title: "Allocation'ı yayımla",
          description:
            'Çalışma alanının allocation politikasını yayımlar. Bu işlemde accountingKey veya allocationKey kullanılabilir.',
        },
      },
      reconcileAttemptUsage: {
        en: {
          title: 'Reconcile attempt usage',
          description:
            'Submits input and output token counts for a run attempt. Returns 409 if the usage conflicts with the attempt’s accounting record.',
        },
        tr: {
          title: 'Denemenin kullanım verilerini doğrula',
          description:
            'Bir run denemesi için girdi ve çıktı token sayılarını gönderir. Kullanım verileri denemenin accounting kaydıyla çelişirse 409 döner.',
        },
      },
    },
  },
];
