const SERVICE_NAME = "EscalationService";

import type { Monitor, MonitorStatusResponse, Notification } from "@/types/index.js";
import type { ILogger } from "@/utils/logger.js";
import type { IIncidentsRepository } from "@/repositories/index.js";
import type { INotificationProvider } from "@/service/infrastructure/notificationProviders/INotificationProvider.js";
import type { INotificationMessageBuilder } from "@/service/infrastructure/notificationMessageBuilder.js";
import type { ISettingsService } from "@/service/system/settingsService.js";
import type { MonitorActionDecision } from "@/service/infrastructure/SuperSimpleQueue/SuperSimpleQueueHelper.js";

export interface IEscalationService {
	handleEscalations(monitor: Monitor, monitorStatusResponse: MonitorStatusResponse): Promise<void>;
}

export class EscalationService implements IEscalationService {
	private incidentsRepository: IIncidentsRepository;
	private emailProvider: INotificationProvider;
	private notificationMessageBuilder: INotificationMessageBuilder;
	private settingsService: ISettingsService;
	private logger: ILogger;

	constructor(
		incidentsRepository: IIncidentsRepository,
		emailProvider: INotificationProvider,
		notificationMessageBuilder: INotificationMessageBuilder,
		settingsService: ISettingsService,
		logger: ILogger
	) {
		this.incidentsRepository = incidentsRepository;
		this.emailProvider = emailProvider;
		this.notificationMessageBuilder = notificationMessageBuilder;
		this.settingsService = settingsService;
		this.logger = logger;
	}

	handleEscalations = async (monitor: Monitor, monitorStatusResponse: MonitorStatusResponse): Promise<void> => {
		const escalationRules = monitor.escalationRules ?? [];
		if (escalationRules.length === 0) {
			return;
		}

		if (monitor.status !== "down" && monitor.status !== "breached") {
			return;
		}

		const activeIncident = await this.incidentsRepository.findActiveByMonitorId(monitor.id, monitor.teamId);
		if (!activeIncident) {
			return;
		}

		const incidentStartMs = new Date(activeIncident.startTime).getTime();
		if (!Number.isFinite(incidentStartMs)) {
			this.logger.warn({
				message: "Invalid incident start time for escalation evaluation",
				service: SERVICE_NAME,
				method: "handleEscalations",
				details: { incidentId: activeIncident.id, startTime: activeIncident.startTime },
			});
			return;
		}

		const elapsedMinutes = Math.floor((Date.now() - incidentStartMs) / (60 * 1000));
		const rules = escalationRules
			.filter((rule) => rule.delayMinutes > 0 && rule.emails.length > 0)
			.sort((a, b) => a.delayMinutes - b.delayMinutes);

		for (const rule of rules) {
			if (elapsedMinutes < rule.delayMinutes) {
				continue;
			}

			const ruleEmails = Array.from(new Set(rule.emails.map((email) => email.toLowerCase())));
			const stepKey = `${rule.delayMinutes}:${ruleEmails.slice().sort().join(",")}`;
			if ((activeIncident.escalationStepsSent ?? []).includes(stepKey)) {
				continue;
			}

			const decision: MonitorActionDecision = {
				shouldCreateIncident: false,
				shouldResolveIncident: false,
				shouldSendNotification: true,
				incidentReason: null,
				notificationReason: monitor.status === "breached" ? "threshold_breach" : "status_change",
			};

			const settings = this.settingsService.getSettings();
			const clientHost = settings.clientHost || "Host not defined";
			const message = this.notificationMessageBuilder.buildMessage(monitor, monitorStatusResponse, decision, clientHost);
			message.metadata.notificationReason = "escalation";

			message.content.details = [
				...(message.content.details ?? []),
				`Escalation delay reached: ${rule.delayMinutes} minute(s)`,
			];

			const results = await Promise.all(
				ruleEmails.map(async (emailAddress) => {
					const notification: Notification = {
						id: `escalation-${activeIncident.id}-${rule.delayMinutes}-${emailAddress}`,
						userId: monitor.userId,
						teamId: monitor.teamId,
						type: "email",
						notificationName: `Escalation ${rule.delayMinutes}m`,
						address: emailAddress,
						createdAt: new Date().toISOString(),
						updatedAt: new Date().toISOString(),
					};
					return this.emailProvider.sendMessage(notification, message);
				})
			);

			const allSucceeded = results.every(Boolean);
			if (!allSucceeded) {
				this.logger.warn({
					message: "Escalation email send had failures",
					service: SERVICE_NAME,
					method: "handleEscalations",
					details: {
						incidentId: activeIncident.id,
						monitorId: monitor.id,
						delayMinutes: rule.delayMinutes,
						totalRecipients: ruleEmails.length,
						succeeded: results.filter(Boolean).length,
					},
				});
				continue;
			}

			const marked = await this.incidentsRepository.markEscalationStepSent(activeIncident.id, activeIncident.teamId, stepKey);
			if (!marked) {
				this.logger.debug({
					message: "Escalation step already marked by another worker",
					service: SERVICE_NAME,
					method: "handleEscalations",
					details: { incidentId: activeIncident.id, stepKey },
				});
			}
		}
	};
}
