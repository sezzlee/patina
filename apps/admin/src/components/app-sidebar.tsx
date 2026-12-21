import { Link } from '@tanstack/react-router';
import {
  ActivityIcon,
  MessageSquareWarningIcon,
  BoxesIcon,
  CoinsIcon,
  KeyRoundIcon,
  LanguagesIcon,
  LayersIcon,
  LogOutIcon,
  RadioIcon,
  SparklesIcon,
  type LucideIcon,
} from 'lucide-react';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
} from '@/components/ui/sidebar';
import { logout } from '@/functions/access.functions';
import { m } from '@/paraglide/messages';
import { getLocale, isLocale, locales, setLocale } from '@/paraglide/runtime';

type NavSection = {
  to:
    | '/applications'
    | '/profiles'
    | '/providers'
    | '/skills'
    | '/live'
    | '/runs'
    | '/problems'
    | '/costs';
  label: () => string;
  icon: LucideIcon;
};

const configSections: readonly NavSection[] = [
  { to: '/applications', label: m.applications_title, icon: BoxesIcon },
  { to: '/profiles', label: m.nav_profiles, icon: LayersIcon },
  { to: '/providers', label: m.nav_providers, icon: KeyRoundIcon },
  { to: '/skills', label: m.nav_skills, icon: SparklesIcon },
];

const observabilitySections: readonly NavSection[] = [
  { to: '/live', label: m.nav_live, icon: RadioIcon },
  { to: '/runs', label: m.nav_runs, icon: ActivityIcon },
  { to: '/problems', label: m.nav_problems, icon: MessageSquareWarningIcon },
  { to: '/costs', label: m.nav_costs, icon: CoinsIcon },
];

const languageNames = { en: 'English', tr: 'Türkçe' };

export function AppSidebar({ password }: { password: boolean }) {
  const locale = getLocale();
  return (
    <Sidebar>
      <SidebarHeader className="border-b border-sidebar-border">
        <div className="flex items-center gap-2.5 px-2 py-1.5">
          <svg
            width="26"
            height="26"
            viewBox="0 0 16 16"
            aria-hidden="true"
            className="shrink-0"
          >
            <path fill="var(--primary)" d="M1 1h4v11l-4 3z" />
            <path fill="var(--copper)" d="M5 1h7l3 4H5z" />
            <path fill="var(--patina)" d="M11 5h4v3l-3 3H5V8h6z" />
          </svg>
          <div className="flex min-w-0 flex-col">
            <p className="truncate font-heading text-sm font-semibold leading-tight">
              Patina
            </p>
            <p className="truncate text-[11px] text-muted-foreground">
              {m.shell_subtitle()}
            </p>
          </div>
        </div>
      </SidebarHeader>
      <SidebarContent>
        <SidebarGroup>
          <SidebarGroupLabel>{m.nav_configuration()}</SidebarGroupLabel>
          <SidebarGroupContent>
            <SidebarMenu>
              {configSections.map(({ to, label, icon: Icon }) => (
                <SidebarMenuItem key={to}>
                  <SidebarMenuButton asChild>
                    <Link to={to} activeProps={{ 'data-active': true }}>
                      <Icon />
                      <span>{label()}</span>
                    </Link>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              ))}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
        <SidebarGroup>
          <SidebarGroupLabel>{m.nav_monitoring()}</SidebarGroupLabel>
          <SidebarGroupContent>
            <SidebarMenu>
              {observabilitySections.map(({ to, label, icon: Icon }) => (
                <SidebarMenuItem key={to}>
                  <SidebarMenuButton asChild>
                    <Link to={to} activeProps={{ 'data-active': true }}>
                      <Icon />
                      <span>{label()}</span>
                    </Link>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              ))}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>
      <SidebarFooter>
        <Select
          value={locale}
          onValueChange={(nextLocale) => {
            if (isLocale(nextLocale)) void setLocale(nextLocale);
          }}
        >
          <SelectTrigger aria-label={m.shell_language()} className="w-full">
            <LanguagesIcon />
            <SelectValue>{languageNames[locale]}</SelectValue>
          </SelectTrigger>
          <SelectContent>
            {locales.map((option) => (
              <SelectItem key={option} value={option} lang={option}>
                {languageNames[option]}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        {password && (
          <form action={logout.url} method="post">
            <SidebarMenuButton type="submit">
              <LogOutIcon />
              {m.shell_sign_out()}
            </SidebarMenuButton>
          </form>
        )}
      </SidebarFooter>
    </Sidebar>
  );
}
